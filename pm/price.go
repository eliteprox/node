package pm

import (
	"errors"
	"math/big"
	"strings"
)

// ConvertRunnerPrice converts a runner's USD quote to whole wei per second or
// per fixed job. The exchange rate is supplied explicitly by the operator.
// Rounding upward avoids advertising a zero-wei charge for a positive quote.
// Unit conversion follows Josh Allmann's go-livepeer/ai/runner/live_runner.go:
// 5c8d3df277e38b403be5d3ca06cf27bf88ced224 and 2183b6755be5989d3041a5c1c9bf981997c51f91.
func ConvertRunnerPrice(priceUSD, unit string, weiPerUSD *big.Rat) (*big.Int, string, error) {
	price, ok := new(big.Rat).SetString(strings.TrimSpace(priceUSD))
	if !ok || price.Sign() <= 0 || weiPerUSD == nil || weiPerUSD.Sign() <= 0 {
		return nil, "", errors.New("positive USD price and wei-per-usd rate are required")
	}
	price.Mul(price, weiPerUSD)
	switch strings.ToLower(strings.TrimSpace(unit)) {
	case "", "hour":
		price.Quo(price, big.NewRat(3600, 1))
		unit = "seconds"
	case "fixed":
		unit = "fixed"
	default:
		return nil, "", errors.New("payment unit must be hour or fixed")
	}
	wei := new(big.Int).Quo(price.Num(), price.Denom())
	if new(big.Int).Rem(price.Num(), price.Denom()).Sign() != 0 {
		wei.Add(wei, big.NewInt(1))
	}
	if wei.Sign() <= 0 || !wei.IsInt64() {
		return nil, "", errors.New("converted wei price exceeds supported range")
	}
	return wei, unit, nil
}

// ConvertTokenPrices converts USD per million tokens into whole wei per token.
// Each rate rounds upward, the same way ConvertRunnerPrice does, so a positive
// quote never advertises a zero-wei token.
func ConvertTokenPrices(inputUSDPerMillion, outputUSDPerMillion string, weiPerUSD *big.Rat) (*big.Int, *big.Int, error) {
	if weiPerUSD == nil || weiPerUSD.Sign() <= 0 {
		return nil, nil, errors.New("positive USD price and wei-per-usd rate are required")
	}
	input, err := weiPerToken(inputUSDPerMillion, weiPerUSD)
	if err != nil {
		return nil, nil, err
	}
	output, err := weiPerToken(outputUSDPerMillion, weiPerUSD)
	if err != nil {
		return nil, nil, err
	}
	return input, output, nil
}

func weiPerToken(usdPerMillion string, weiPerUSD *big.Rat) (*big.Int, error) {
	price, ok := new(big.Rat).SetString(strings.TrimSpace(usdPerMillion))
	if !ok || price.Sign() <= 0 {
		return nil, errors.New("positive USD price and wei-per-usd rate are required")
	}
	price.Mul(price, weiPerUSD)
	price.Quo(price, big.NewRat(1_000_000, 1))
	wei := new(big.Int).Quo(price.Num(), price.Denom())
	if new(big.Int).Rem(price.Num(), price.Denom()).Sign() != 0 {
		wei.Add(wei, big.NewInt(1))
	}
	if wei.Sign() <= 0 || !wei.IsInt64() {
		return nil, errors.New("converted wei price exceeds supported range")
	}
	return wei, nil
}
