package orchestrator

import (
	"math/big"
	"slices"
	"sort"
)

var winProbabilityDivisors = func() []*big.Int {
	// Prime factors of 2^256-1, the denominator of the encoded win probability.
	factors := []string{
		"3", "5", "17", "257", "641", "65537", "274177", "6700417",
		"67280421310721", "59649589127497217", "5704689200685129054721",
	}
	primes := make([]*big.Int, 0, len(factors))
	for _, factor := range factors {
		prime, _ := new(big.Int).SetString(factor, 10)
		primes = append(primes, prime)
	}
	return divisorsFromPrimes(primes)
}()

// exactTicketFaces prepares a search for the largest face that can encode the
// required EV exactly under a supplied cap.
func exactTicketFaces(ev *big.Rat, feeDivisors []*big.Int) func(*big.Int) *big.Int {
	// For EV a/b in lowest terms, face × encoded odds must equal a × (M/b),
	// where M is maxWinProb. Split each face divisor across the two factors.
	var remainder big.Int
	scaled, _ := new(big.Int).QuoRem(maxWinProb, ev.Denom(), &remainder)
	if remainder.Sign() != 0 {
		return nil
	}
	var oddsDivisors []*big.Int
	for _, divisor := range winProbabilityDivisors {
		if remainder.Mod(scaled, divisor).Sign() == 0 {
			oddsDivisors = append(oddsDivisors, divisor)
		}
	}
	var faceDivisors []*big.Int
	for _, divisor := range feeDivisors {
		if remainder.Mod(ev.Num(), divisor).Sign() == 0 {
			faceDivisors = append(faceDivisors, divisor)
		}
	}
	return func(limit *big.Int) *big.Int {
		best := new(big.Int)
		for _, divisor := range faceDivisors {
			if divisor.Cmp(limit) > 0 {
				break
			}
			remaining := new(big.Int).Quo(limit, divisor)
			index := sort.Search(len(oddsDivisors), func(i int) bool {
				return oddsDivisors[i].Cmp(remaining) > 0
			})
			face := new(big.Int).Mul(divisor, oddsDivisors[index-1])
			if face.Cmp(best) > 0 {
				best = face
			}
		}
		if ev.Cmp(new(big.Rat).SetInt(best)) >= 0 {
			return nil
		}
		return best
	}
}

func divisorsFromPrimes(primes []*big.Int) []*big.Int {
	slices.SortFunc(primes, (*big.Int).Cmp)
	divisors := []*big.Int{big.NewInt(1)}
	var power big.Int
	var base []*big.Int
	for i, prime := range primes {
		if i == 0 || prime.Cmp(primes[i-1]) != 0 {
			base = divisors
			power.SetInt64(1)
		}
		power.Mul(&power, prime)
		for _, divisor := range base {
			divisors = append(divisors, new(big.Int).Mul(divisor, &power))
		}
	}
	slices.SortFunc(divisors, (*big.Int).Cmp)
	return divisors
}

func primeFactors(n *big.Int) []*big.Int {
	if n.Cmp(big.NewInt(1)) <= 0 {
		return nil
	}
	if n.ProbablyPrime(8) {
		return []*big.Int{n}
	}
	factor := findFactor(n)
	return append(primeFactors(factor), primeFactors(new(big.Int).Quo(n, factor))...)
}

func findFactor(n *big.Int) *big.Int {
	var x, y, divisor big.Int
	for _, p := range []int64{2, 3, 5} {
		prime := big.NewInt(p)
		if divisor.Mod(n, prime).Sign() == 0 {
			return prime
		}
	}
	// Pollard's rho factors the integer quote without scanning up to its square root.
	one := big.NewInt(1)
	for c := big.NewInt(1); ; c.Add(c, one) {
		step := func(x *big.Int) { x.Mul(x, x).Add(x, c).Mod(x, n) }
		x.SetInt64(2)
		y.Set(&x)
		for {
			step(&x)
			step(&y)
			step(&y)
			divisor.Sub(&x, &y)
			divisor.GCD(nil, nil, &divisor, n)
			if divisor.Cmp(n) == 0 {
				break
			}
			if divisor.Cmp(one) > 0 {
				return &divisor
			}
		}
	}
}
