package pm

import (
	"math"
	"math/big"
	"sync"
	"sync/atomic"
)

// CoveredWins returns the number of full payouts that the batch can fund.
func CoveredWins(count int, face, available *big.Int) int {
	if count <= 0 || face == nil || face.Sign() <= 0 || available == nil || available.Sign() <= 0 {
		return 0
	}
	covered := new(big.Int).Quo(available, face)
	if !covered.IsInt64() || covered.Int64() >= int64(count) {
		return count
	}
	return int(covered.Int64())
}

// BatchRiskAllowed bounds the overflow probability at 0.1% and the reduction
// in expected payout conditional on acceptance at 1%.
func BatchRiskAllowed(count, covered int, odds *big.Int) bool {
	if count < 1 || count > MaxTicketBatchSize || covered < 1 ||
		odds == nil || odds.Sign() <= 0 || odds.Cmp(maxWinProb) >= 0 {
		return false
	}
	if covered >= count {
		return true
	}
	if cutoff := batchRiskCutoffs[count][covered].odds.Load(); cutoff != nil {
		return odds.Cmp(cutoff) <= 0
	}

	return batchRiskAllowed(count, covered, odds)
}

func batchRiskAllowed(count, covered int, odds *big.Int) bool {
	// A ticket wins when a uniform 256-bit hash is strictly below odds.
	// The accounting EV uses 2^256-1 instead and is unaffected by this check.
	p, _ := new(big.Float).SetInt(odds).Float64()
	overflow, boundary := binomialOverflow(count, covered, math.Ldexp(p, -256))
	// If X is the number of winners, the conditional haircut is
	// (n-k)*P(X=k)/(n*P(X<=k)). Compare without dividing by P(X<=k).
	haircutMargin := float64(count-covered)*boundary/float64(count) - (1-overflow)/100
	overflowMargin := overflow - 0.001
	// With at most 100 terms, the margin accommodates float64 error in the
	// recurrence and summation. Resolve either near-boundary check exactly.
	const tolerance = 1e-12
	if overflowMargin > tolerance || haircutMargin > tolerance {
		return false
	}
	if overflowMargin < -tolerance && haircutMargin < -tolerance {
		return true
	}
	return batchRiskAllowedExact(count, covered, odds)
}

// Metered quotes share the same cutoff for a given count and coverage. Only
// compute it when the fee fits but the preferred metered odds are too high.
var batchRiskCutoffs [MaxTicketBatchSize + 1][MaxTicketBatchSize + 1]struct {
	once sync.Once
	odds atomic.Pointer[big.Int]
}

// BatchRiskOddsLimit returns the highest encoded odds that satisfy the risk
// limits for a partially backed batch. The result belongs to the caller.
func BatchRiskOddsLimit(count, covered int) *big.Int {
	if count < 1 || count > MaxTicketBatchSize || covered < 1 {
		return new(big.Int)
	}
	if covered >= count {
		return new(big.Int).Sub(maxWinProb, big.NewInt(1))
	}
	cutoff := &batchRiskCutoffs[count][covered]
	cutoff.once.Do(func() {
		low, high := new(big.Int), new(big.Int).Set(maxWinProb)
		var mid, gap big.Int
		for gap.Sub(high, low).BitLen() > 1 {
			mid.Add(low, high).Rsh(&mid, 1)
			if batchRiskAllowed(count, covered, &mid) {
				low.Set(&mid)
			} else {
				high.Set(&mid)
			}
		}
		cutoff.odds.Store(low)
	})
	return new(big.Int).Set(cutoff.odds.Load())
}

func binomialOverflow(count, covered int, p float64) (overflow, boundary float64) {
	// Start at the more probable endpoint. For p > 0.5, iterate on the
	// number of losses and stop after reaching the winning boundary.
	wins, step, terms := 0, 1, count
	if p > 0.5 {
		wins, step, terms, p = count, -1, count-covered, 1-p
	}
	term := math.Pow(1-p, float64(count))
	ratio := p / (1 - p)
	for i := 0; i <= terms; i++ {
		if wins == covered {
			boundary = term
		} else if wins > covered {
			overflow += term
		}
		wins += step
		term *= float64(count-i) / float64(i+1) * ratio
	}
	return overflow, boundary
}

func batchRiskAllowedExact(count, covered int, odds *big.Int) bool {
	// Work with integer probability weights over the common denominator
	// (2^256)^n. Each recurrence division is exact.
	hashSpace := new(big.Int).Lsh(big.NewInt(1), 256)
	lose := new(big.Int).Sub(hashSpace, odds)
	term := new(big.Int).Exp(lose, big.NewInt(int64(count)), nil)
	keep := new(big.Int).Set(term)
	var multiplier, divisor big.Int
	for wins := 1; wins <= covered; wins++ {
		term.Mul(term, multiplier.SetInt64(int64(count-wins+1)))
		term.Mul(term, odds)
		term.Quo(term, divisor.Mul(divisor.SetInt64(int64(wins)), lose))
		keep.Add(keep, term)
	}
	total := new(big.Int).Lsh(big.NewInt(1), uint(count)*256)
	tail := new(big.Int).Sub(total, keep)
	tail.Mul(tail, multiplier.SetInt64(1000))
	if tail.Cmp(total) > 0 {
		return false
	}
	term.Mul(term, multiplier.SetInt64(100*int64(count-covered)))
	keep.Mul(keep, multiplier.SetInt64(int64(count)))
	return term.Cmp(keep) <= 0
}
