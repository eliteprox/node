// Adapted from go-livepeer's rs/external-signer branch, eth/web3signer.go,
// by Rick Staa (MIT; see LICENSE). Node checks every result before use.
package eth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/ethereum/go-ethereum/accounts"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	gethrpc "github.com/ethereum/go-ethereum/rpc"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
	"github.com/livepeer/node/destination"
)

// ExternalSigner signs through a service speaking the eth_* signing methods of
// Web3Signer, so the key stays outside this process. Results must match both
// the account and the request: a misconfigured service cannot cause an
// unintended signature to be used or broadcast.
type ExternalSigner struct {
	rpc     *gethrpc.Client
	account ethcommon.Address
	timeout time.Duration
}

var _ Signer = (*ExternalSigner)(nil)

// ValidateExternalSignerURL rejects endpoints whose credentials would be lost
// or exposed: the URL is ordinary configuration, not a secret.
func ValidateExternalSignerURL(endpoint *url.URL) error {
	if destination.ValidateURL(endpoint) != nil || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
		return errors.New("external signer must be an absolute HTTP or HTTPS URL without credentials, query or fragment")
	}
	return nil
}

// OpenExternalSigner connects to endpoint and requires it to serve account.
// Timeout bounds each request in addition to the caller's context.
func OpenExternalSigner(ctx context.Context, endpoint *url.URL, account ethcommon.Address, timeout time.Duration) (*ExternalSigner, error) {
	if err := ValidateExternalSignerURL(endpoint); err != nil {
		return nil, err
	}
	if account == (ethcommon.Address{}) {
		return nil, errors.New("external signer requires an account address")
	}
	if timeout <= 0 {
		return nil, errors.New("external signer timeout must be positive")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// A payment signs its tickets in sequence. Keep connections for concurrent
	// payments instead of reopening them for every ticket.
	transport.MaxIdleConnsPerHost = 64
	client, _, err := dialJSONRPC(endpoint, boundedRPCTransport{RoundTripper: transport}, timeout)
	if err != nil {
		return nil, errors.New("invalid external signer endpoint")
	}
	s := &ExternalSigner{rpc: client, account: account, timeout: timeout}
	if err := s.Ready(ctx); err != nil {
		client.Close()
		return nil, err
	}
	return s, nil
}

func (s *ExternalSigner) Address() ethcommon.Address { return s.account }

// Ready requires the service to answer and still serve the account.
func (s *ExternalSigner) Ready(ctx context.Context) error {
	var served []ethcommon.Address
	if err := s.call(ctx, &served, "eth_accounts"); err != nil {
		return err
	}
	if !slices.Contains(served, s.account) {
		return fmt.Errorf("external signer does not serve account %s", s.account.Hex())
	}
	return nil
}

func (s *ExternalSigner) SignMessage(ctx context.Context, message []byte) ([]byte, error) {
	return s.sign(ctx, accounts.TextHash(message), "eth_sign", hexutil.Bytes(message))
}

func (s *ExternalSigner) SignTypedData(ctx context.Context, data apitypes.TypedData) ([]byte, error) {
	hash, err := TypedDataHash(data)
	if err != nil {
		return nil, err
	}
	// JSON number literals lose precision above 2^53 in many decoders, so send
	// integers as decimal strings.
	data.Message, _ = decimalStrings(data.Message).(map[string]any)
	return s.sign(ctx, hash, "eth_signTypedData", data)
}

func (s *ExternalSigner) SignTransaction(ctx context.Context, tx *types.Transaction, chainID *big.Int) (*types.Transaction, error) {
	if chainID == nil || chainID.Sign() <= 0 {
		return nil, errors.New("external signing requires a chain ID")
	}
	data, accessList := hexutil.Bytes(tx.Data()), tx.AccessList()
	args := apitypes.SendTxArgs{
		From: ethcommon.NewMixedcaseAddress(s.account), Nonce: hexutil.Uint64(tx.Nonce()), Gas: hexutil.Uint64(tx.Gas()),
		Value: hexutil.Big(*tx.Value()), Data: &data, ChainID: (*hexutil.Big)(chainID),
	}
	if to := tx.To(); to != nil {
		args.To = new(ethcommon.NewMixedcaseAddress(*to))
	}
	switch tx.Type() {
	case types.LegacyTxType:
		args.GasPrice = (*hexutil.Big)(tx.GasPrice())
	case types.DynamicFeeTxType:
		args.MaxFeePerGas, args.MaxPriorityFeePerGas = (*hexutil.Big)(tx.GasFeeCap()), (*hexutil.Big)(tx.GasTipCap())
		args.AccessList = &accessList
	default:
		return nil, fmt.Errorf("external signing does not support transaction type %d", tx.Type())
	}
	var raw hexutil.Bytes
	if err := s.call(ctx, &raw, "eth_signTransaction", args); err != nil {
		return nil, err
	}
	signed := new(types.Transaction)
	if err := signed.UnmarshalBinary(raw); err != nil {
		return nil, errors.New("external signer returned an invalid transaction")
	}
	rules := types.LatestSignerForChainID(chainID)
	// A legacy signature without replay protection reports chain ID zero.
	if signed.Type() != tx.Type() || signed.ChainId().Cmp(chainID) != 0 || rules.Hash(signed) != rules.Hash(tx) {
		return nil, errors.New("external signer returned a different transaction")
	}
	if from, err := types.Sender(rules, signed); err != nil || from != s.account {
		return nil, errors.New("external signer returned a transaction from another account")
	}
	return signed, nil
}

// sign requests a signature over hash and normalizes V to 27 or 28.
func (s *ExternalSigner) sign(ctx context.Context, hash []byte, method string, payload any) ([]byte, error) {
	var sig hexutil.Bytes
	if err := s.call(ctx, &sig, method, s.account, payload); err != nil {
		return nil, err
	}
	if len(sig) != crypto.SignatureLength {
		return nil, errors.New("external signer returned an invalid signature")
	}
	recovery := bytes.Clone(sig)
	if recovery[64] >= 27 {
		recovery[64] -= 27
	}
	r, v := new(big.Int).SetBytes(recovery[:32]), recovery[64]
	// Ticket verification and contracts reject malleable high-S signatures.
	if !crypto.ValidateSignatureValues(v, r, new(big.Int).SetBytes(recovery[32:64]), true) {
		return nil, errors.New("external signer returned an invalid signature")
	}
	public, err := crypto.SigToPub(hash, recovery)
	if err != nil || crypto.PubkeyToAddress(*public) != s.account {
		return nil, errors.New("external signer returned a signature for another account or message")
	}
	recovery[64] += 27
	return recovery, nil
}

func (s *ExternalSigner) call(ctx context.Context, result any, method string, args ...any) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return safeSignerError(s.rpc.CallContext(ctx, result, method, args...))
}

// safeSignerError keeps endpoints and service-supplied text out of logs and
// durable state. The service's own log has the reason for a refusal.
func safeSignerError(err error) error {
	if err == nil {
		return nil
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, cause) {
			return fmt.Errorf("external signer request: %w", cause)
		}
	}
	var httpError gethrpc.HTTPError
	if errors.As(err, &httpError) {
		return fmt.Errorf("external signer returned HTTP %d", httpError.StatusCode)
	}
	var rpcError gethrpc.Error
	if errors.As(err, &rpcError) {
		return fmt.Errorf("external signer refused the request with error %d", rpcError.ErrorCode())
	}
	return errors.New("external signer is unavailable or returned an invalid response")
}

// decimalStrings copies value with its integers written as decimal strings.
func decimalStrings(value any) any {
	switch v := value.(type) {
	case *big.Int:
		return v.String()
	case json.Number:
		return v.String()
	case map[string]any:
		copied := make(map[string]any, len(v))
		for name, item := range v {
			copied[name] = decimalStrings(item)
		}
		return copied
	case []any:
		copied := make([]any, len(v))
		for i, item := range v {
			copied[i] = decimalStrings(item)
		}
		return copied
	default:
		return value
	}
}
