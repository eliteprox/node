package wire

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTokenPriceRoundTrip(t *testing.T) {
	original := OrchestratorInfo{
		Transcoder: "https://orch.example",
		Price:      PriceInfo{PricePerUnit: 1, UnitsPerPrice: 1},
		TokenPrice: TokenPrice{InputWeiPerToken: 15, OutputWeiPerToken: 60},
		Auth:       AuthToken{SessionID: "session_1", Expiration: 10, Token: []byte{1, 2, 3}},
	}
	decoded, err := DecodeOrchestratorInfo(EncodeOrchestratorInfo(original))
	require.NoError(t, err)
	require.Equal(t, original.TokenPrice, decoded.TokenPrice)
	require.Equal(t, original.Price, decoded.Price)
	require.Equal(t, original.Transcoder, decoded.Transcoder)

	legacy, err := DecodeOrchestratorInfo(EncodeOrchestratorInfo(OrchestratorInfo{Transcoder: "https://orch.example", Price: PriceInfo{PricePerUnit: 9, UnitsPerPrice: 1}}))
	require.NoError(t, err)
	require.True(t, legacy.TokenPrice.IsZero())

	payment := Payment{ExpectedPrice: PriceInfo{PricePerUnit: 1, UnitsPerPrice: 1}, ExpectedTokenPrice: original.TokenPrice, PayerAddress: []byte{9}}
	decodedPayment, err := DecodePayment(EncodePayment(payment))
	require.NoError(t, err)
	require.Equal(t, payment.ExpectedTokenPrice, decodedPayment.ExpectedTokenPrice)
	require.Equal(t, payment.ExpectedPrice, decodedPayment.ExpectedPrice)
}

func FuzzDecodeEnvelopes(f *testing.F) {
	f.Add([]byte{0x0a, 0x01, 0x78})
	f.Add([]byte{0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = DecodeOrchestratorInfo(data)
		_, _ = DecodePayment(data)
		_, _ = DecodeSegData(data)
	})
}
