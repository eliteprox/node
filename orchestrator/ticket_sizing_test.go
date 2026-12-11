package orchestrator

import (
	"context"
	"math/big"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/pm"
	"github.com/stretchr/testify/require"
)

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
			_, face, _, err := engine.quoteTicket(t.Context(), common.HexToAddress("0x5678"), 10, "fixed")
			require.NoError(t, err)
			require.Equal(t, big.NewInt(tt.face), face)
		})
	}
}

func TestQuotedBatchFitsAvailableReserve(t *testing.T) {
	sizing := TicketSizing{PayerPolicy: pm.PayerPolicy{
		MaxTicketEV: big.NewRat(30_000_000_000_000, 1), MaxBatchEV: big.NewRat(3_000_000_000_000_000, 1), DepositMultiplier: 1,
	}, MeteredTicketSeconds: 3}
	reserve := big.NewInt(526_552_682_532_519)
	for _, tt := range []struct {
		unit              string
		price, openingFee int64
		tickets           int
	}{
		{"fixed", 201_300_000_000_000, 201_300_000_000_000, 7},
		{"seconds", 10_000_000_000, 10_000_000_000 * pm.InitialLivePaymentSeconds, 4},
	} {
		t.Run(tt.unit, func(t *testing.T) {
			face, odds, err := sizing.ticketTerms(big.NewInt(1_053_105_365_065_039), reserve, tt.price, tt.unit)
			require.NoError(t, err)
			count, err := pm.RemoteBatchSize(pm.TicketParams{FaceValue: face, WinProb: odds}, big.NewRat(tt.openingFee, 1), new(big.Rat))
			require.NoError(t, err)
			require.Equal(t, tt.tickets, count)
			require.Equal(t, new(big.Int).Quo(reserve, big.NewInt(int64(count))), face)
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
	require.Equal(t, 7, count)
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
	face, odds, err := sizing.ticketTerms(baseline, reserve, 3_000_000_000_000, "fixed")
	require.NoError(t, err)
	require.Equal(t, baseline, face)
	count, err := pm.RemoteBatchSize(pm.TicketParams{FaceValue: face, WinProb: odds}, sizing.MaxTicketEV, new(big.Rat))
	require.NoError(t, err)
	require.Equal(t, 2, count)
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

func TestTokenSessionTicketsTargetTicketEVCeiling(t *testing.T) {
	policy := pm.DefaultPayerPolicy()
	sizing := TicketSizing{PayerPolicy: policy, MeteredTicketSeconds: 3, MinFaceValue: arbitrumRedemptionFeeWei + 1}
	baseline := big.NewInt(2_400_000_000_000_000)
	available := big.NewInt(290_000_000_000_000_000)
	// Token sessions advertise price 1; the quote must not shrink to a 1 wei EV ticket.
	face, odds, err := sizing.ticketTerms(baseline, available, 1, "tokens")
	require.NoError(t, err)
	require.Equal(t, baseline, face)
	ev := new(big.Rat).SetFrac(new(big.Int).Mul(face, odds), maxWinProb)
	require.LessOrEqual(t, ev.Cmp(policy.MaxTicketEV), 0)
	floor := new(big.Rat).Mul(policy.MaxTicketEV, big.NewRat(999, 1000))
	require.GreaterOrEqual(t, ev.Cmp(floor), 0)
	// A face value below the redemption estimate is refused rather than quoted.
	_, _, err = sizing.ticketTerms(big.NewInt(10_000_000_000_000), available, 1, "tokens")
	require.ErrorIs(t, err, errQuoteUnpayable)
}
