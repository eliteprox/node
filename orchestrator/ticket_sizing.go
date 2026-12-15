package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/pm"
)

// TicketSizing limits the exposure of ticket parameters quoted by the orchestrator.
type TicketSizing struct {
	pm.PayerPolicy
	MeteredTicketSeconds int64
	MinFaceValue         int64
}

// Fixed estimate from finalized Arbitrum One redemption receipts.
const arbitrumRedemptionFeeWei int64 = 12_000_000_000_000

func (s TicketSizing) validate() error {
	if s.MeteredTicketSeconds < 1 {
		return errors.New("metered ticket duration must be positive")
	}
	return s.PayerPolicy.Validate()
}

func NewAdaptivePaymentEngine(store *RedeemerDB, chain pm.PaymentChain, recipient common.Address, baseline *big.Int, sizing TicketSizing) (*PaymentEngine, error) {
	if err := sizing.validate(); err != nil {
		return nil, err
	}
	engine, err := newPaymentEngine(store, chain, recipient, baseline)
	if err != nil {
		return nil, err
	}
	sizing.MaxTicketEV = new(big.Rat).Set(sizing.MaxTicketEV)
	sizing.MaxBatchEV = new(big.Rat).Set(sizing.MaxBatchEV)
	engine.sizing = &sizing
	return engine, nil
}

var errQuoteUnpayable = errors.New("quote cannot be paid within ticket EV and funding limits")

func (e *PaymentEngine) quoteTicket(ctx context.Context, payer common.Address, price int64, unit string) (pm.ChainSnapshot, *big.Int, *big.Int, error) {
	if e.sizing == nil {
		snapshot, err := e.chain.Snapshot(ctx)
		if err == nil {
			err = e.observeSnapshot(snapshot)
		}
		return snapshot, e.faceValue, e.winProb, err
	}
	funds, err := e.chain.PayerFunds(ctx, payer, e.recipient)
	if err != nil {
		return pm.ChainSnapshot{}, nil, nil, err
	}
	if err := e.observeSnapshot(funds.Snapshot); err != nil {
		return pm.ChainSnapshot{}, nil, nil, err
	}
	if err := pm.ValidatePayerFunds(funds); err != nil {
		return pm.ChainSnapshot{}, nil, nil, fmt.Errorf("%w: %v", pm.ErrPayerUnavailable, err)
	}
	available, err := e.store.AvailableCollateral(ctx, payer, e.recipient, funds)
	if err != nil {
		return pm.ChainSnapshot{}, nil, nil, err
	}
	if available.Sign() <= 0 {
		return pm.ChainSnapshot{}, nil, nil, pm.ErrPayerUnavailable
	}
	deposit := new(big.Int).Quo(funds.Deposit, big.NewInt(e.sizing.DepositMultiplier))
	if deposit.Sign() <= 0 {
		return pm.ChainSnapshot{}, nil, nil, pm.ErrPayerUnavailable
	}
	face, odds, err := e.sizing.ticketTerms(minBigInt(e.faceValue, deposit), available, price, unit)
	return funds.Snapshot, face, odds, err
}

func minBigInt(a, b *big.Int) *big.Int {
	if a.Cmp(b) <= 0 {
		return a
	}
	return b
}

func (s TicketSizing) ticketTerms(faceLimit, available *big.Int, price int64, unit string) (*big.Int, *big.Int, error) {
	metered := unit == "seconds"
	fee := big.NewRat(price, 1)
	var meteredEV *big.Rat
	if metered {
		meteredEV = new(big.Rat).Mul(fee, big.NewRat(s.MeteredTicketSeconds, 1))
		fee.Mul(fee, big.NewRat(pm.InitialLivePaymentSeconds, 1))
	}
	if unit == "tokens" {
		// A tokens session advertises price 1 and is billed for input and output
		// tokens after generation, so no quote bounds its fee. Its tickets target
		// the per-ticket EV ceiling, as metered tickets target their cadence, and
		// the payer carries any credit a batch leaves over.
		fee = new(big.Rat).Set(s.MaxTicketEV)
		meteredEV = new(big.Rat).Set(s.MaxTicketEV)
	}
	// At or above the available collateral, a full batch cannot cover the
	// fee with odds below 1. A partial batch would need odds at least k/n
	// for k backed wins, which exceeds the overflow limit for every batch size.
	if fee.Cmp(s.MaxBatchEV) > 0 || fee.Num().Cmp(available) >= 0 {
		return nil, nil, errQuoteUnpayable
	}
	minimumFace := big.NewInt(max(1, s.MinFaceValue))
	var feeDivisors []*big.Int
	for count := 1; count <= pm.MaxTicketBatchSize; count++ {
		tickets := big.NewRat(int64(count), 1)
		requiredEV := new(big.Rat).Quo(fee, tickets)
		limitEV := new(big.Rat).Quo(s.MaxBatchEV, tickets)
		if s.MaxTicketEV.Cmp(limitEV) < 0 {
			limitEV = s.MaxTicketEV
		}
		limit := requiredEV.Cmp(limitEV)
		if limit > 0 || (limit == 0 && new(big.Int).Mod(maxWinProb, requiredEV.Denom()).Sign() != 0) {
			continue
		}

		var exactFace func(*big.Int) *big.Int
		exactPrepared := false
		for backing := 1; backing <= count; {
			face := minBigInt(faceLimit, new(big.Int).Quo(available, big.NewInt(int64(backing))))
			if face.Cmp(minimumFace) < 0 {
				break
			}
			covered := pm.CoveredWins(count, face, available)
			odds, round := selectTicketOdds(face, requiredEV, limitEV, meteredEV, count, covered)
			if round && limit < 0 {
				// A narrow EV interval can miss the odds grid at the largest
				// face. Check nearby faces before falling back to exact EV.
				// Bound the scan independently of the configured wei amounts.
				const maxRoundingProbes = 32
				probe := new(big.Int).Set(face)
				one := big.NewInt(1)
				for i := 0; i < maxRoundingProbes && round; i++ {
					probe.Sub(probe, one)
					if probe.Cmp(minimumFace) < 0 || pm.CoveredWins(count, probe, available) != covered {
						break
					}
					odds, round = selectTicketOdds(probe, requiredEV, limitEV, meteredEV, count, covered)
					if odds != nil {
						face = probe
					}
				}
			}
			if round {
				if !exactPrepared {
					exactPrepared = true
					if new(big.Int).Mod(maxWinProb, requiredEV.Denom()).Sign() == 0 {
						if feeDivisors == nil {
							feeDivisors = divisorsFromPrimes(primeFactors(fee.Num()))
						}
						exactFace = exactTicketFaces(requiredEV, feeDivisors)
					}
				}
				if exactFace != nil {
					if adjusted := exactFace(face); adjusted != nil && adjusted.Cmp(minimumFace) >= 0 &&
						pm.CoveredWins(count, adjusted, available) == covered {
						face = adjusted
						odds, _ = selectTicketOdds(face, requiredEV, limitEV, meteredEV, count, covered)
					}
				}
			}
			if odds != nil {
				params := pm.TicketParams{FaceValue: face, WinProb: odds}
				actual, err := pm.RemoteBatchSize(params, fee, new(big.Rat))
				if err == nil && actual <= count && pm.BatchRiskAllowed(actual, covered, odds) {
					return face, odds, nil
				}
			}
			// Smaller faces within this coverage require higher odds. A
			// smaller exact face in the next tier competes with that tier's
			// largest face on the next pass.
			backing = covered + 1
		}
	}
	return nil, nil, errQuoteUnpayable
}

// selectTicketOdds reports whether rounding leaves an empty range that a
// smaller, exactly representable face may resolve.
func selectTicketOdds(face *big.Int, requiredEV, limitEV, meteredEV *big.Rat, count, covered int) (*big.Int, bool) {
	minOdds := ticketProbability(requiredEV, face, big.Ceil)
	if !pm.BatchRiskAllowed(count, covered, minOdds) {
		return nil, false
	}
	maxOdds := minBigInt(ticketProbability(limitEV, face, big.Floor), new(big.Int).Sub(maxWinProb, big.NewInt(1)))
	if meteredEV != nil {
		cadenceOdds := ticketProbability(meteredEV, face, big.Ceil)
		if minOdds.Cmp(cadenceOdds) > 0 {
			// Both bounds round up. If they already differ by more than one,
			// shrinking the face cannot bring them together.
			return nil, new(big.Int).Sub(minOdds, cadenceOdds).BitLen() == 1
		}
		maxOdds = minBigInt(maxOdds, cadenceOdds)
	}
	if minOdds.Cmp(maxOdds) > 0 {
		return nil, true
	}
	if meteredEV == nil {
		return minOdds, false
	}
	if pm.BatchRiskAllowed(count, covered, maxOdds) {
		return maxOdds, false
	}
	return pm.BatchRiskOddsLimit(count, covered), false
}

func ticketProbability(ev *big.Rat, face *big.Int, rounding big.RoundingMode) *big.Int {
	scaled := new(big.Int).Mul(ev.Num(), maxWinProb)
	denominator := new(big.Int).Mul(ev.Denom(), face)
	odds, _ := new(big.Int).Divide(scaled, denominator, nil, rounding)
	return odds
}
