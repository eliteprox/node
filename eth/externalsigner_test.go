package eth

import (
	"context"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/common/math"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
	"github.com/livepeer/node/internal/test"
	"github.com/stretchr/testify/require"
)

func openExternal(t *testing.T, service *test.ExternalSigner) *ExternalSigner {
	t.Helper()
	signer, err := OpenExternalSigner(t.Context(), service.URL, service.Address, 5*time.Second)
	require.NoError(t, err)
	return signer
}

func dynamicTx(nonce uint64) *types.Transaction {
	return types.NewTx(&types.DynamicFeeTx{ChainID: big.NewInt(42161), Nonce: nonce, GasTipCap: big.NewInt(1), GasFeeCap: big.NewInt(200), Gas: 90000, To: new(common.HexToAddress("0x1234")), Value: big.NewInt(5), Data: []byte{1, 2, 3, 4}})
}

// Local and external signing must be interchangeable, byte for byte.
func TestSignersAgree(t *testing.T) {
	key, err := OpenKeystoreFile(test.WriteFixedKeystore(t))
	require.NoError(t, err)
	external := openExternal(t, test.NewExternalSigner(t))
	require.Equal(t, key.Address(), external.Address())
	for _, message := range [][]byte{nil, {}, []byte("orchestrator"), {0, 255, '\n'}, crypto.Keccak256([]byte("ticket"))} {
		want, err := key.SignMessage(t.Context(), message)
		require.NoError(t, err)
		got, err := external.SignMessage(t.Context(), message)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	large, _ := new(big.Int).SetString("9007199254740993", 10) // Not representable as a float64.
	data := apitypes.TypedData{
		Types:       apitypes.Types{"EIP712Domain": {{Name: "name", Type: "string"}, {Name: "chainId", Type: "uint256"}}, "Value": {{Name: "n", Type: "uint256"}, {Name: "list", Type: "int256[]"}, {Name: "text", Type: "string"}}},
		PrimaryType: "Value", Domain: apitypes.TypedDataDomain{Name: "Numbers", ChainId: math.NewHexOrDecimal256(42161)},
		Message: map[string]any{"n": large, "list": []any{big.NewInt(-5), large}, "text": "hi"},
	}
	want, err := key.SignTypedData(t.Context(), data)
	require.NoError(t, err)
	got, err := external.SignTypedData(t.Context(), data)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Same(t, large, data.Message["n"], "signing must not change the caller's data")
	for name, tx := range map[string]*types.Transaction{
		"dynamic":     dynamicTx(7),
		"access list": types.NewTx(&types.DynamicFeeTx{ChainID: big.NewInt(42161), GasTipCap: new(big.Int), GasFeeCap: big.NewInt(1), Gas: 21000, To: new(common.Address), Value: new(big.Int), AccessList: types.AccessList{{Address: common.HexToAddress("0x9"), StorageKeys: []common.Hash{{1}}}}}),
		"legacy":      types.NewTx(&types.LegacyTx{Nonce: 7, GasPrice: big.NewInt(100), Gas: 21000, To: new(common.Address), Value: new(big.Int)}),
		"creation":    types.NewTx(&types.DynamicFeeTx{ChainID: big.NewInt(42161), GasTipCap: new(big.Int), GasFeeCap: big.NewInt(1), Gas: 21000, Value: new(big.Int), Data: []byte{1}}),
	} {
		t.Run(name, func(t *testing.T) {
			want, err := key.SignTransaction(t.Context(), tx, big.NewInt(42161))
			require.NoError(t, err)
			got, err := external.SignTransaction(t.Context(), tx, big.NewInt(42161))
			require.NoError(t, err)
			require.Equal(t, want.Hash(), got.Hash())
		})
	}
	_, err = external.SignTransaction(t.Context(), types.NewTx(&types.BlobTx{}), big.NewInt(42161))
	require.ErrorContains(t, err, "transaction type 3")
	_, err = external.SignTransaction(t.Context(), dynamicTx(1), nil)
	require.ErrorContains(t, err, "chain ID")
}

func TestExternalSignerRejectsMismatchedResults(t *testing.T) {
	service := test.NewExternalSigner(t)
	external := openExternal(t, service)
	fixed, err := crypto.HexToECDSA("0000000000000000000000000000000000000000000000000000000000000001")
	require.NoError(t, err)
	other, err := crypto.GenerateKey()
	require.NoError(t, err)
	message := []byte("ticket")
	signature := func(hash []byte) hexutil.Bytes {
		sig, err := crypto.Sign(hash, fixed)
		require.NoError(t, err)
		return sig
	}
	valid := signature(accounts.TextHash(message))
	foreign, err := crypto.Sign(accounts.TextHash(message), other)
	require.NoError(t, err)
	highS := append(hexutil.Bytes(nil), valid...)
	new(big.Int).Sub(crypto.S256().Params().N, new(big.Int).SetBytes(valid[32:64])).FillBytes(highS[32:64])
	highS[64] ^= 1
	badV := append(hexutil.Bytes(nil), valid...)
	badV[64] = 29
	for name, reply := range map[string]any{
		"another account": hexutil.Bytes(foreign), "another message": signature(accounts.TextHash([]byte("other"))),
		"missing message prefix": signature(crypto.Keccak256(message)), "high S": highS, "invalid V": badV,
		"short": valid[:64], "empty": hexutil.Bytes{}, "null": nil, "not hex": "signature",
	} {
		t.Run("signature from "+name, func(t *testing.T) {
			service.Reply("eth_sign", reply)
			_, err := external.SignMessage(t.Context(), message)
			require.ErrorContains(t, err, "external signer")
		})
	}
	chainID := big.NewInt(42161)
	encode := func(tx *types.Transaction, rules types.Signer, own bool) hexutil.Bytes {
		key := other
		if own {
			key = fixed
		}
		signed, err := types.SignTx(tx, rules, key)
		require.NoError(t, err)
		raw, err := signed.MarshalBinary()
		require.NoError(t, err)
		return raw
	}
	legacy := types.NewTx(&types.LegacyTx{Nonce: 7, GasPrice: big.NewInt(100), Gas: 21000, To: new(common.Address), Value: new(big.Int)})
	rules := types.LatestSignerForChainID(chainID)
	unsigned, err := dynamicTx(7).MarshalBinary()
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		request *types.Transaction
		reply   hexutil.Bytes
	}{
		{"another account", dynamicTx(7), encode(dynamicTx(7), rules, false)},
		{"another nonce", dynamicTx(7), encode(dynamicTx(8), rules, true)},
		{"another type", dynamicTx(7), encode(legacy, rules, true)},
		{"another chain", legacy, encode(legacy, types.LatestSignerForChainID(big.NewInt(1)), true)},
		{"no replay protection", legacy, encode(legacy, types.HomesteadSigner{}, true)},
		{"no signature", dynamicTx(7), unsigned},
		{"garbage", dynamicTx(7), hexutil.Bytes{2, 1}},
	} {
		t.Run("transaction with "+tc.name, func(t *testing.T) {
			service.Reply("eth_signTransaction", tc.reply)
			_, err := external.SignTransaction(t.Context(), tc.request, chainID)
			require.ErrorContains(t, err, "external signer returned")
		})
	}
}

func TestExternalSignerFailuresAreSanitized(t *testing.T) {
	service := test.NewExternalSigner(t)
	external := openExternal(t, service)
	service.Reply("eth_sign", test.SignerRefusal("private policy detail"))
	_, err := external.SignMessage(t.Context(), nil)
	require.EqualError(t, err, "external signer refused the request with error -32000")
	service.SetDown(true)
	_, err = external.SignMessage(t.Context(), nil)
	require.EqualError(t, err, "external signer returned HTTP 503")
	require.Error(t, external.Ready(t.Context()))
	service.SetDown(false)
	require.NoError(t, external.Ready(t.Context()))
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = external.SignMessage(canceled, nil)
	require.ErrorIs(t, err, context.Canceled)

	service.Reply("eth_accounts", []common.Address{common.HexToAddress("0x1234")})
	require.ErrorContains(t, external.Ready(t.Context()), "does not serve account")
	_, err = OpenExternalSigner(t.Context(), service.URL, service.Address, time.Second)
	require.ErrorContains(t, err, "does not serve account "+service.Address.Hex())

	stop := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-stop }))
	defer slow.Close()
	defer close(stop)
	endpoint, err := url.Parse(slow.URL)
	require.NoError(t, err)
	_, err = OpenExternalSigner(t.Context(), endpoint, service.Address, 20*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotContains(t, err.Error(), endpoint.Host)

	var followed atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Add(1) }))
	defer target.Close()
	redirect := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusTemporaryRedirect))
	defer redirect.Close()
	endpoint, err = url.Parse(redirect.URL)
	require.NoError(t, err)
	_, err = OpenExternalSigner(t.Context(), endpoint, service.Address, time.Second)
	require.ErrorContains(t, err, "HTTP 307")
	require.Zero(t, followed.Load(), "signing requests must not follow redirects")
}

func TestSignerConfig(t *testing.T) {
	service := test.NewExternalSigner(t)
	valid := SignerConfig{Account: &service.Address, ExternalSigner: service.URL, ExternalSignerTimeout: time.Second}
	signer, err := OpenSigner(t.Context(), valid)
	require.NoError(t, err)
	require.IsType(t, (*ExternalSigner)(nil), signer)
	for _, tc := range []struct {
		name, want string
		change     func(*SignerConfig)
	}{
		{"no account", "requires --account", func(c *SignerConfig) { c.Account = nil }},
		{"empty account", "requires --account", func(c *SignerConfig) { c.Account = new(common.Address) }},
		{"keystore", "cannot be combined", func(c *SignerConfig) { c.KeystoreFile = "key.json" }},
		{"password", "cannot be combined", func(c *SignerConfig) { c.KeystorePassword = new(string) }},
		{"password file", "cannot be combined", func(c *SignerConfig) { c.KeystorePasswordFile = "password" }},
		{"timeout", "timeout must be positive", func(c *SignerConfig) { c.ExternalSignerTimeout = 0 }},
		{"credentials", "without credentials", func(c *SignerConfig) {
			c.ExternalSigner = &url.URL{Scheme: "http", Host: "signer", User: url.User("token")}
		}},
		{"query", "without credentials", func(c *SignerConfig) { c.ExternalSigner = &url.URL{Scheme: "http", Host: "signer", RawQuery: "key=1"} }},
		{"scheme", "HTTP or HTTPS", func(c *SignerConfig) { c.ExternalSigner = &url.URL{Scheme: "ws", Host: "signer"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := valid
			tc.change(&config)
			_, err := OpenSigner(t.Context(), config)
			require.ErrorContains(t, err, tc.want)
		})
	}
	file, password := test.WriteFixedKeystore(t)
	signer, err = OpenSigner(t.Context(), SignerConfig{KeystoreFile: file, KeystorePasswordFile: password})
	require.NoError(t, err)
	require.IsType(t, (*Key)(nil), signer)
	signer, err = OpenSigner(t.Context(), SignerConfig{KeystoreFile: file, KeystorePasswordFile: "/missing"})
	require.Error(t, err)
	require.Nil(t, signer, "a failed open must not return a typed nil")
}
