package wire

import (
	"math/big"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPayerMetadataRoundTrip(t *testing.T) {
	limits := PayerEVLimits{TicketEV: big.NewRat(123, 2), BatchEV: big.NewRat(456, 1)}
	encoded := EncodePayerMetadata(limits)
	require.Equal(t, "tev=61&bev=456", encoded)
	require.Equal(t, "tev=0", EncodePayerMetadata(PayerEVLimits{TicketEV: big.NewRat(1, 2)}))
	decoded, err := ParsePayerMetadata(encoded + "&future=value")
	require.NoError(t, err)
	require.Equal(t, PayerEVLimits{TicketEV: big.NewRat(61, 1), BatchEV: limits.BatchEV}, decoded)

	// An oversized entry is omitted independently of the other limit.
	limit, ok := new(big.Rat).SetString(strings.Repeat("9", 61))
	require.True(t, ok)
	require.Equal(t, "bev=456", EncodePayerMetadata(PayerEVLimits{TicketEV: limit, BatchEV: limits.BatchEV}))
	decoded, err = ParsePayerMetadata("bev=456")
	require.NoError(t, err)
	require.Nil(t, decoded.TicketEV)
	require.Equal(t, limits.BatchEV, decoded.BatchEV)
}

func TestPayerMetadataEncodedSize(t *testing.T) {
	pair := "tev=" + strings.Repeat("9", 60)
	require.Len(t, pair, 64)
	_, err := ParsePayerMetadata(pair)
	require.NoError(t, err)
	_, err = ParsePayerMetadata(pair + "1")
	require.ErrorContains(t, err, "64 bytes")

	header := strings.Repeat("x="+strings.Repeat("a", 62)+"&", 7) + "y=" + strings.Repeat("a", 57) + "&tev=1"
	require.Len(t, header, 520)
	limits, err := ParsePayerMetadata(header)
	require.NoError(t, err)
	require.Equal(t, "1", limits.TicketEV.RatString())
	_, err = ParsePayerMetadata(header + "1")
	require.ErrorContains(t, err, "520 bytes")
}

func TestMalformedPayerMetadata(t *testing.T) {
	for _, raw := range []string{"", "tev", "=1", "tev=", "tev=0", "tev=-1", "tev=0.5", "tev=1e9", "tev=1/2", "tev=1%2F2", "tev=1&%74ev=2", "bev=1&bev=2", "future=%zz", "tev=1&"} {
		t.Run(raw, func(t *testing.T) {
			_, err := ParsePayerMetadata(raw)
			require.Error(t, err)
		})
	}
}
