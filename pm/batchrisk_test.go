package pm

import (
	"math/big"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

func riskOdds(numerator, denominator int64) *big.Int {
	hashSpace := new(big.Int).Lsh(big.NewInt(1), 256)
	return new(big.Int).Quo(new(big.Int).Mul(hashSpace, big.NewInt(numerator)), big.NewInt(denominator))
}

func TestBatchRiskLimits(t *testing.T) {
	require.False(t, BatchRiskAllowed(5, 1, riskOdds(32, 760)))
	require.True(t, BatchRiskAllowed(5, 2, riskOdds(32, 760)))
	require.False(t, BatchRiskAllowed(5, 2, riskOdds(32, 625)))
	require.True(t, BatchRiskAllowed(5, 3, riskOdds(32, 417)))
	require.False(t, BatchRiskAllowed(1, 0, riskOdds(1, 1000)))
	require.True(t, BatchRiskAllowed(100, 100, new(big.Int).Sub(maxWinProb, big.NewInt(1))))

	// For two tickets and one funded win, the haircut is p/(1+p).
	// Adjacent encoded odds straddle the exact 1% limit.
	boundary := riskOdds(1, 99)
	require.True(t, BatchRiskAllowed(2, 1, boundary))
	require.False(t, BatchRiskAllowed(2, 1, new(big.Int).Add(boundary, big.NewInt(1))))

	// Adjacent odds straddling P(Binomial(100, p) > 11) = 0.001,
	// computed with integer binomial weights. The haircut also passes.
	overflowBoundary, ok := new(big.Int).SetString("4852965607042054599335943201237536866064614171500636050751441054380969588280", 10)
	require.True(t, ok)
	require.True(t, BatchRiskAllowed(100, 11, overflowBoundary))
	require.False(t, BatchRiskAllowed(100, 11, new(big.Int).Add(overflowBoundary, big.NewInt(1))))
}

func TestBatchRiskAgreesWithExactArithmetic(t *testing.T) {
	random := rand.New(rand.NewPCG(12, 42))
	for i := 0; i < 500; i++ {
		n := 2 + random.IntN(MaxTicketBatchSize-1)
		k := 1 + random.IntN(n-1)
		odds := riskOdds(1+random.Int64N(99999), 100000)
		require.Equal(t, batchRiskAllowedExact(n, k, odds), BatchRiskAllowed(n, k, odds), "count=%d covered=%d odds=%s", n, k, odds)
	}
}
