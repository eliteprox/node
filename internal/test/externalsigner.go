package test

import (
	"crypto/ecdsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/accounts"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
	"github.com/stretchr/testify/require"
)

// ExternalSigner serves Web3Signer's eth_* signing methods for one account.
type ExternalSigner struct {
	URL     *url.URL
	Address common.Address
	key     *ecdsa.PrivateKey
	mu      sync.Mutex
	down    bool
	replies map[string]any
	calls   map[string]int
}

// SignerRefusal makes the service answer with a JSON-RPC error.
type SignerRefusal string

// NewExternalSigner uses the account written by WriteFixedKeystore.
func NewExternalSigner(t testing.TB) *ExternalSigner {
	t.Helper()
	key, err := crypto.HexToECDSA("0000000000000000000000000000000000000000000000000000000000000001")
	require.NoError(t, err)
	s := &ExternalSigner{key: key, Address: crypto.PubkeyToAddress(key.PublicKey), replies: map[string]any{}, calls: map[string]int{}}
	server := httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(server.Close)
	s.URL, err = url.Parse(server.URL)
	require.NoError(t, err)
	return s
}

// SetDown makes every request fail until it is cleared.
func (s *ExternalSigner) SetDown(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = down
}

// Reply overrides the result of one method.
func (s *ExternalSigner) Reply(method string, result any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replies[method] = result
}

// Calls returns how often a method was requested, including while down.
func (s *ExternalSigner) Calls(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[method]
}

func (s *ExternalSigner) serve(w http.ResponseWriter, r *http.Request) {
	var request struct {
		ID     json.RawMessage
		Method string
		Params []json.RawMessage
	}
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.calls[request.Method]++
	down := s.down
	result, replaced := s.replies[request.Method]
	s.mu.Unlock()
	if down {
		http.Error(w, "private signer outage detail", http.StatusServiceUnavailable)
		return
	}
	if !replaced {
		var err error
		if result, err = s.sign(request.Method, request.Params); err != nil {
			result = SignerRefusal(err.Error())
		}
	}
	response := map[string]any{"jsonrpc": "2.0", "id": request.ID}
	if refusal, refused := result.(SignerRefusal); refused {
		response["error"] = map[string]any{"code": -32000, "message": string(refusal)}
	} else {
		response["result"] = result
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(response)
}

func (s *ExternalSigner) sign(method string, params []json.RawMessage) (any, error) {
	signature := func(hash []byte) (any, error) {
		sig, err := crypto.Sign(hash, s.key)
		return hexutil.Bytes(sig), err // V of 0 or 1; clients normalize it.
	}
	switch method {
	case "eth_accounts":
		return []common.Address{s.Address}, nil
	case "eth_sign":
		var message hexutil.Bytes
		if err := json.Unmarshal(params[1], &message); err != nil {
			return nil, err
		}
		return signature(accounts.TextHash(message))
	case "eth_signTypedData":
		var data apitypes.TypedData
		if err := json.Unmarshal(params[1], &data); err != nil {
			return nil, err
		}
		hash, _, err := apitypes.TypedDataAndHash(data)
		if err != nil {
			return nil, err
		}
		return signature(hash)
	case "eth_signTransaction":
		var args apitypes.SendTxArgs
		if err := json.Unmarshal(params[0], &args); err != nil {
			return nil, err
		}
		tx, err := args.ToTransaction()
		if err != nil {
			return nil, err
		}
		signed, err := types.SignTx(tx, types.LatestSignerForChainID(args.ChainID.ToInt()), s.key)
		if err != nil {
			return nil, err
		}
		raw, err := signed.MarshalBinary()
		return hexutil.Bytes(raw), err
	default:
		return SignerRefusal("method not found"), nil
	}
}
