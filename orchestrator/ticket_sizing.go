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
	// A batch's EV is strictly below its total face value.
	if fee.Cmp(s.MaxBatchEV) > 0 || fee.Num().Cmp(available) >= 0 {
		return nil, nil, errQuoteUnpayable
	}
	type exactQuote struct {
		faceLimit *big.Int
		ev        *big.Rat
	}
	var exactQuotes []exactQuote
	minimumFace := big.NewInt(max(1, s.MinFaceValue))
	for count := int64(1); count <= pm.MaxTicketBatchSize; count++ {
		// Every ticket in the quoted batch may win.
		face := minBigInt(faceLimit, new(big.Int).Quo(available, big.NewInt(count)))
		if face.Cmp(minimumFace) < 0 {
			break
		}
		tickets := big.NewRat(count, 1)
		requiredEV := new(big.Rat).Quo(fee, tickets)
		limitEV := new(big.Rat).Quo(s.MaxBatchEV, tickets)
		if s.MaxTicketEV.Cmp(limitEV) < 0 {
			limitEV = s.MaxTicketEV
		}
		limit := requiredEV.Cmp(limitEV)
		if limit > 0 {
			continue
		}
		if odds := selectTicketOdds(face, requiredEV, limitEV, meteredEV); odds != nil {
			return face, odds, nil
		}
		if limit == 0 {
			exactQuotes = append(exactQuotes, exactQuote{face, requiredEV})
		}
	}
	// Prefer the funded baseline. At the ceiling, try a smaller face value
	// that can encode the exact fee when every normal quote failed.
	if len(exactQuotes) == 0 {
		return nil, nil, errQuoteUnpayable
	}
	feeDivisors := divisorsFromPrimes(primeFactors(fee.Num()))
	for _, quote := range exactQuotes {
		face := exactTicketFace(quote.ev, quote.faceLimit, feeDivisors)
		if face != nil && face.Cmp(minimumFace) >= 0 {
			if odds := selectTicketOdds(face, quote.ev, quote.ev, meteredEV); odds != nil {
				return face, odds, nil
			}
		}
	}
	return nil, nil, errQuoteUnpayable
}

func selectTicketOdds(face *big.Int, requiredEV, limitEV, meteredEV *big.Rat) *big.Int {
	maxOdds := minBigInt(ticketProbability(limitEV, face, big.Floor), new(big.Int).Sub(maxWinProb, big.NewInt(1)))
	if meteredEV != nil {
		maxOdds = minBigInt(maxOdds, ticketProbability(meteredEV, face, big.Ceil))
	}
	minOdds := ticketProbability(requiredEV, face, big.Ceil)
	if minOdds.Cmp(maxOdds) > 0 {
		return nil
	}
	if meteredEV != nil {
		// Aim for the cadence EV while fitting the full opening batch.
		return maxOdds
	}
	return minOdds
}

func ticketProbability(ev *big.Rat, face *big.Int, rounding big.RoundingMode) *big.Int {
	scaled := new(big.Int).Mul(ev.Num(), maxWinProb)
	denominator := new(big.Int).Mul(ev.Denom(), face)
	odds, _ := new(big.Int).Divide(scaled, denominator, nil, rounding)
	return odds
}
