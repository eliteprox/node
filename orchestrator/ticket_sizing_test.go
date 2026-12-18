package orchestrator

import (
	"context"
	"errors"
	"math"
	"math/big"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/pm"
	"github.com/stretchr/testify/require"
)

func TestQuoteChecksFeeLimitsBeforeFunding(t *testing.T) {
	fundingErr := errors.New("funding lookup attempted")
	chain := &recipientTestChain{funds: func(context.Context, pm.PayerFunds) (pm.PayerFunds, error) {
		return pm.PayerFunds{}, fundingErr
	}}
	engine := &PaymentEngine{chain: chain}
	largeBatch := new(big.Rat).Mul(big.NewRat(math.MaxInt64, 1), big.NewRat(pm.InitialLivePaymentSeconds+1, 1))
	for _, tc := range []struct {
		name, unit    string
		price         int64
		ticket, batch *big.Rat
		want          error
	}{
		{"above batch limit", "fixed", 100, big.NewRat(10, 1), big.NewRat(199, 2), errQuoteUnpayable},
		{"at batch limit", "fixed", 100, big.NewRat(10, 1), big.NewRat(100, 1), fundingErr},
		{"above 100 ticket limit", "seconds", 11, big.NewRat(109, 100), big.NewRat(200, 1), errQuoteUnpayable},
		{"at 100 ticket limit", "seconds", 11, big.NewRat(11, 10), big.NewRat(200, 1), fundingErr},
		{"metered opening fee above maximum int64", "seconds", math.MaxInt64, big.NewRat(math.MaxInt64, 1), big.NewRat(math.MaxInt64, 1), errQuoteUnpayable},
		{"metered price limit above maximum int64", "seconds", math.MaxInt64, big.NewRat(math.MaxInt64, 1), largeBatch, fundingErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := pm.PayerPolicy{MaxTicketEV: tc.ticket, MaxBatchEV: tc.batch, DepositMultiplier: 1}
			sizing := TicketSizing{PayerPolicy: policy, MeteredTicketSeconds: 3}
			_, _, _, err := engine.quoteTicket(t.Context(), common.HexToAddress("0x5678"), tc.price, tc.unit, sizing.withQuoteLimits())
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestQuoteFaceValueCaps(t *testing.T) {
	store, err := OpenRedeemerDB(filepath.Join(t.TempDir(), "tickets.sqlite"))
	require.NoError(t, err)
	defer store.Close()
	chain := &recipientTestChain{active: true, block: 50}
	policy := pm.DefaultPayerPolicy()
	policy.DepositMultiplier = 2
	engine, err := NewAdaptivePaymentEngine(store, chain, common.HexToAddress("0x1234"), big.NewInt(1000), TicketSizing{PayerPolicy: policy, MeteredTicketSeconds: 3})
	require.NoError(t, err)
	for _, tt := range []struct {
		name                   string
		deposit, reserve, face int64
	}{
		{"baseline", 6000, 5000, 1000},
		{"deposit multiplier", 1600, 5000, 800},
		{"claimable reserve", 6000, 700, 700},
	} {
		t.Run(tt.name, func(t *testing.T) {
			chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
				funds.Deposit, funds.Reserve = big.NewInt(tt.deposit), big.NewInt(tt.reserve)
				return funds, nil
			}
			_, face, _, err := engine.quoteTicket(t.Context(), common.HexToAddress("0x5678"), 10, "fixed", engine.sizing)
			require.NoError(t, err)
			require.Equal(t, big.NewInt(tt.face), face)
		})
	}
}

func TestQuotedBatchFitsReserveRisk(t *testing.T) {
	sizing := TicketSizing{PayerPolicy: pm.PayerPolicy{
		MaxTicketEV: big.NewRat(30_000_000_000_000, 1), MaxBatchEV: big.NewRat(3_000_000_000_000_000, 1), DepositMultiplier: 1,
	}, MeteredTicketSeconds: 3}
	reserve := big.NewInt(526_552_682_532_519)
	for _, tt := range []struct {
		unit              string
		price, openingFee int64
		tickets, backed   int
	}{
		{"fixed", 201_300_000_000_000, 201_300_000_000_000, 7, 6},
		{"seconds", 10_000_000_000, 10_000_000_000 * pm.InitialLivePaymentSeconds, 4, 1},
	} {
		t.Run(tt.unit, func(t *testing.T) {
			face, odds, err := sizing.ticketTerms(big.NewInt(1_053_105_365_065_039), reserve, tt.price, tt.unit)
			require.NoError(t, err)
			count, err := pm.RemoteBatchSize(pm.TicketParams{FaceValue: face, WinProb: odds}, big.NewRat(tt.openingFee, 1), new(big.Rat))
			require.NoError(t, err)
			require.Equal(t, tt.tickets, count)
			require.Equal(t, new(big.Int).Quo(reserve, big.NewInt(int64(tt.backed))), face)
			require.True(t, pm.BatchRiskAllowed(count, tt.backed, odds))
		})
	}
}

func TestMeteredOpeningFitsBatchLimit(t *testing.T) {
	sizing := TicketSizing{PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3}
	const rate = 1_800_000_000_000
	limit := big.NewInt(1_053_105_365_065_039)
	reserve := new(big.Int).Mul(limit, big.NewInt(pm.MaxTicketBatchSize))
	face, odds, err := sizing.ticketTerms(limit, reserve, rate, "seconds")
	require.NoError(t, err)
	params := pm.TicketParams{FaceValue: face, WinProb: odds}
	count, err := pm.RemoteBatchSize(params, big.NewRat(rate*pm.InitialLivePaymentSeconds, 1), new(big.Rat))
	require.NoError(t, err)
	require.Equal(t, 6, count)
	ev := new(big.Rat).SetFrac(new(big.Int).Mul(face, odds), maxWinProb)
	require.LessOrEqual(t, new(big.Rat).Mul(ev, big.NewRat(int64(count), 1)).Cmp(sizing.MaxBatchEV), 0)
	_, _, err = sizing.ticketTerms(limit, reserve, 2_000_000_000_001, "seconds")
	require.ErrorIs(t, err, errQuoteUnpayable)
}

func TestQuoteAtExactBatchEVLimit(t *testing.T) {
	sizing := TicketSizing{PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3}
	for _, tc := range []struct {
		name, unit       string
		price, faceLimit int64
		count            int
	}{
		{"fixed", "fixed", 20_000_000_000_000, 2_400_000_000_000_000, 8},
		{"metered", "seconds", 2_000_000_000_000, 2_400_000_000_000_000, 8},
		{"smaller face limit", "fixed", 20_000_000_000_000, 1_675_104_250_001, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := big.NewInt(tc.faceLimit)
			reserve := new(big.Int).Mul(limit, big.NewInt(pm.MaxTicketBatchSize))
			face, odds, err := sizing.ticketTerms(limit, reserve, tc.price, tc.unit)
			require.NoError(t, err)
			count, err := pm.RemoteBatchSize(pm.TicketParams{FaceValue: face, WinProb: odds}, sizing.MaxBatchEV, new(big.Rat))
			require.NoError(t, err)
			require.Equal(t, tc.count, count)
			ev := new(big.Rat).SetFrac(new(big.Int).Mul(face, odds), maxWinProb)
			require.LessOrEqual(t, ev.Cmp(sizing.MaxTicketEV), 0)
			require.Zero(t, new(big.Rat).Mul(ev, big.NewRat(int64(count), 1)).Cmp(sizing.MaxBatchEV))
		})
	}
	_, _, err := sizing.ticketTerms(big.NewInt(2_400_000_000_000_000), sizing.MaxBatchEV.Num(), 20_000_000_000_000, "fixed")
	require.ErrorIs(t, err, errQuoteUnpayable)
}

func TestQuoteKeepsFundedFaceValueWhenBatchFits(t *testing.T) {
	sizing := TicketSizing{PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3}
	baseline := big.NewInt(2_400_000_000_000_000)
	reserve := new(big.Int).Mul(baseline, big.NewInt(2))
	const fee = 2_999_999_999_999
	face, odds, err := sizing.ticketTerms(baseline, reserve, fee, "fixed")
	require.NoError(t, err)
	require.Equal(t, baseline, face)
	count, err := pm.RemoteBatchSize(pm.TicketParams{FaceValue: face, WinProb: odds}, big.NewRat(fee, 1), new(big.Rat))
	require.NoError(t, err)
	require.Equal(t, 1, count)

	face, odds, err = sizing.ticketTerms(baseline, reserve, sizing.MaxTicketEV.Num().Int64(), "fixed")
	require.NoError(t, err)
	require.Less(t, face.Cmp(baseline), 0)
	count, err = pm.RemoteBatchSize(pm.TicketParams{FaceValue: face, WinProb: odds}, sizing.MaxTicketEV, new(big.Rat))
	require.NoError(t, err)
	require.Equal(t, 1, count, "an exact smaller face keeps the opening at one ticket")
}

func TestArbitrumQuotesRequireFaceAboveEstimatedFee(t *testing.T) {
	sizing := Params{ChainID: new(uint64(42161))}.ticketSizing()
	baseline := big.NewInt(2_400_000_000_000_000)
	reserve := big.NewInt(arbitrumRedemptionFeeWei)
	_, _, err := sizing.ticketTerms(baseline, reserve, 1_000_000_000, "fixed")
	require.ErrorIs(t, err, errQuoteUnpayable)
	reserve.Add(reserve, big.NewInt(1))
	face, _, err := sizing.ticketTerms(baseline, reserve, 1_000_000_000, "fixed")
	require.NoError(t, err)
	require.Equal(t, reserve, face)
}

func TestExactTicketAtTightFundingLimit(t *testing.T) {
	const composite = 1_000_003 * 1_000_033
	for _, tt := range []struct {
		name                        string
		price, limit, reserve, face int64
	}{
		{"large probability denominator", 65_536, 65_538, 65_538, 65_537},
		{"composite price", composite, 3*composite + 1, 400 * composite, 3 * composite},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ceiling := big.NewRat(tt.price, 1)
			policy := pm.PayerPolicy{MaxTicketEV: ceiling, MaxBatchEV: ceiling, DepositMultiplier: 1}
			sizing := TicketSizing{PayerPolicy: policy, MeteredTicketSeconds: 3}
			face, odds, err := sizing.ticketTerms(big.NewInt(tt.limit), big.NewInt(tt.reserve), tt.price, "fixed")
			require.NoError(t, err)
			require.Equal(t, big.NewInt(tt.face), face)
			ev := new(big.Rat).SetFrac(new(big.Int).Mul(face, odds), maxWinProb)
			require.Zero(t, ev.Cmp(ceiling))

			if tt.reserve == tt.limit {
				sizing.MinFaceValue = tt.limit
				_, _, err = sizing.ticketTerms(big.NewInt(tt.limit), big.NewInt(tt.reserve), tt.price, "fixed")
				require.ErrorIs(t, err, errQuoteUnpayable, "exact odds must not reduce the face below the minimum")
			}
		})
	}
}

func TestMeteredQuoteLowersOddsBeforeFace(t *testing.T) {
	sizing := TicketSizing{PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3}
	face, odds, err := sizing.ticketTerms(big.NewInt(1000), big.NewInt(2000), 22, "seconds")
	require.NoError(t, err)
	require.Equal(t, int64(1000), face.Int64())
	params := pm.TicketParams{FaceValue: face, WinProb: odds}
	count, err := pm.RemoteBatchSize(params, big.NewRat(220, 1), new(big.Rat))
	require.NoError(t, err)
	require.Equal(t, 4, count)
	require.True(t, pm.BatchRiskAllowed(count, 2, odds))
	require.False(t, pm.BatchRiskAllowed(count, 2, new(big.Int).Add(odds, big.NewInt(1))))
}

func TestExactFiveTicketQuoteUsesRiskSizedReserve(t *testing.T) {
	sizing := TicketSizing{PayerPolicy: pm.PayerPolicy{
		MaxTicketEV: big.NewRat(32_000_000_000_000, 1), MaxBatchEV: big.NewRat(3_200_000_000_000_000, 1), DepositMultiplier: 1,
	}, MeteredTicketSeconds: 3}
	face, odds, err := sizing.ticketTerms(big.NewInt(760_000_000_000_000), big.NewInt(1_250_000_000_000_000), 160_000_000_000_000, "fixed")
	require.NoError(t, err)
	require.Equal(t, int64(414_580_560_729_600), face.Int64())
	params := pm.TicketParams{FaceValue: face, WinProb: odds}
	count, err := pm.RemoteBatchSize(params, big.NewRat(160_000_000_000_000, 1), new(big.Rat))
	require.NoError(t, err)
	require.Equal(t, 5, count)
	require.True(t, pm.BatchRiskAllowed(count, 3, odds))
}

func TestQuoteSearchRoundsWithinCoverage(t *testing.T) {
	hashSpace := new(big.Int).Add(maxWinProb, big.NewInt(1))
	for _, tc := range []struct {
		name                                       string
		fee, reserve, cap, floor, minFace, maxFace int64
		evNumerator, evDenominator, tickets        int64
	}{
		{"exact", 2, 258, 258, 250, 257, 257, 1, 1, 2},
		{"exact at batch limit", 5_000_000_000_000, 77_400_000_000_000, 12_900_000_000_000,
			arbitrumRedemptionFeeWei + 1, 12_850_000_000_000, 12_899_999_999_999, 50_000_000_000, 1, 100},
		{"rounded", 2, 513, 513, 1, 512, 512, 1, 1, 2},
		{"rounded at batch limit", 50, 30_000, 513, 1, 512, 512, 1, 2, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := pm.DefaultPayerPolicy()
			policy.MaxTicketEV = new(big.Rat).SetFrac(new(big.Int).Mul(hashSpace, big.NewInt(tc.evNumerator)),
				new(big.Int).Mul(maxWinProb, big.NewInt(tc.evDenominator)))
			sizing := TicketSizing{PayerPolicy: policy, MeteredTicketSeconds: 3, MinFaceValue: tc.floor}
			face, odds, err := sizing.ticketTerms(big.NewInt(tc.cap), big.NewInt(tc.reserve), tc.fee, "fixed")
			require.NoError(t, err)
			require.GreaterOrEqual(t, face.Int64(), tc.minFace)
			require.LessOrEqual(t, face.Int64(), tc.maxFace)
			count, err := pm.RemoteBatchSize(pm.TicketParams{FaceValue: face, WinProb: odds}, big.NewRat(tc.fee, 1), new(big.Rat))
			require.NoError(t, err)
			require.EqualValues(t, tc.tickets, count)
		})
	}
}
