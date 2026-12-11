package test

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

// RedemptionRPC models independent clients against one account's pending pool.
// All mutable RPC state is synchronized so the same scenarios run under -race.
type RedemptionRPC struct {
	StaleNonceValue                         uint64
	PrepareError                            string
	Wallet                                  common.Address
	Registered, WalletActive                bool
	RegisteredAccount                       common.Address
	Validity, FinalizedRound                int64
	RoundLength                             int64
	RoundHash                               common.Hash
	BlockTime                               uint64
	SnapshotError, ReceiptMissingStatus     bool
	UnavailableRoundHash                    int64
	WaitForRoundHash                        bool
	Block, Round                            int64
	Inactive, ActiveError                   bool
	ActiveRecipient                         common.Address
	OnSend, OnMine                          func(*types.Transaction)
	Mu                                      sync.Mutex
	Tickets                                 map[common.Hash]common.Hash // ticket hash -> randomness hash
	Sent                                    []*types.Transaction
	Pool                                    map[uint64]*types.Transaction
	Receipts                                map[common.Hash]*types.Receipt
	Used                                    map[common.Hash]bool
	Finalized                               bool
	ReceiptError, ReceiptMissing            bool
	StaleNonce                              bool
	FinalizedNonce                          uint64
	FinalizedNonceReads                     int
	FinalizedNonceError, FinalizedNonceNull bool
	RejectNext, LoseNextResponse            bool
	MineAfter                               int
	NonceReads                              int
	ContractCalls                           int
	CallBlocks                              []string // Block argument of each eth_call.
	GasEstimates                            int
	RejectSend                              int
	NonceBarrier                            chan struct{}
	ReceiptHeader                           *types.Header
	Server                                  *httptest.Server
	// Delegated reward reads; the orchestrator is any address but Wallet.
	RewardCaller, LookupError common.Address // LookupError is an orchestrator whose reward caller read fails.
	Bonded, LastRewardRound   int64
	RoundUninitialized        bool
}

// Header returns the same latest execution header served by the fixture.
func (f *RedemptionRPC) Header() *types.Header {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return &types.Header{Number: big.NewInt(f.Block), Difficulty: new(big.Int), BaseFee: big.NewInt(100), Time: f.BlockTime}
}

func NewRedemptionRPC(t *testing.T) *RedemptionRPC {
	t.Helper()
	f := &RedemptionRPC{Tickets: map[common.Hash]common.Hash{}, Pool: map[uint64]*types.Transaction{}, Receipts: map[common.Hash]*types.Receipt{}, Used: map[common.Hash]bool{}, Finalized: true, Block: 100, Round: 1, Validity: 3, FinalizedRound: 1, RoundLength: 100000, ReceiptHeader: &types.Header{Number: big.NewInt(10), Difficulty: new(big.Int), BaseFee: big.NewInt(100)}}
	f.Server = httptest.NewServer(http.HandlerFunc(f.Serve))
	t.Cleanup(f.Server.Close)
	return f
}
func (f *RedemptionRPC) Serve(w http.ResponseWriter, r *http.Request) {
	var request struct {
		ID     json.RawMessage
		Method string
		Params []json.RawMessage
	}
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "bad request", 400)
		return
	}
	f.Mu.Lock()
	var result any = "0x1"
	var failure string
	var barrier chan struct{}
	switch request.Method {
	case "eth_call":
		f.ContractCalls++
		f.CallBlocks = append(f.CallBlocks, string(request.Params[1]))
		var call struct{ Input string }
		_ = json.Unmarshal(request.Params[0], &call)
		selector := func(signature string) bool {
			return strings.HasPrefix(call.Input, fmt.Sprintf("0x%x", crypto.Keccak256([]byte(signature))[:4]))
		}
		finalized := !f.Finalized && len(request.Params) > 1 && strings.Contains(string(request.Params[1]), (&types.Header{Number: big.NewInt(9), Difficulty: new(big.Int), BaseFee: big.NewInt(100)}).Hash().Hex())
		result = fmt.Sprintf("0x%064x", 1)
		if selector("lastInitializedRound()") || selector("currentRound()") {
			round := f.Round
			if finalized {
				round = f.FinalizedRound
			}
			result = fmt.Sprintf("0x%064x", round)
		}
		if selector("ticketValidityPeriod()") {
			result = fmt.Sprintf("0x%064x", f.Validity)
		}
		if selector("currentRoundStartBlock()") {
			result = fmt.Sprintf("0x%064x", 0)
		}
		if selector("roundLength()") {
			result = fmt.Sprintf("0x%064x", f.RoundLength)
		}
		if selector("blockHashForRound(uint256)") && f.RoundHash != (common.Hash{}) {
			result = f.RoundHash.Hex()
		}
		if f.UnavailableRoundHash != 0 && selector("blockHashForRound(uint256)") && strings.HasSuffix(call.Input, fmt.Sprintf("%064x", f.UnavailableRoundHash)) {
			if f.WaitForRoundHash {
				f.Mu.Unlock()
				<-r.Context().Done()
				return
			}
			failure = "round hash unavailable"
		}
		if selector("isActiveTranscoder(address)") {
			f.ActiveRecipient = common.HexToAddress(call.Input[len(call.Input)-40:])
			if f.ActiveError {
				failure = "active lookup unavailable"
			}
			if f.Inactive || (f.ActiveRecipient == f.Wallet && !f.WalletActive) {
				result = fmt.Sprintf("0x%064x", 0)
			}
		}
		if selector("isRegisteredTranscoder(address)") {
			f.RegisteredAccount = common.HexToAddress(call.Input[len(call.Input)-40:])
			result = fmt.Sprintf("0x%064x", 0)
			if f.Registered {
				result = fmt.Sprintf("0x%064x", 1)
			}
		}
		if selector("getDelegator(address)") {
			result = fmt.Sprintf("0x%064x%s", f.Bonded, strings.Repeat(fmt.Sprintf("%064x", 0), 6))
		}
		if selector("currentRoundInitialized()") && f.RoundUninitialized {
			result = fmt.Sprintf("0x%064x", 0)
		}
		if selector("getTranscoder(address)") {
			result = fmt.Sprintf("0x%064x%s", f.LastRewardRound, strings.Repeat(fmt.Sprintf("%064x", 0), 9))
		}
		if selector("getTranscoderEarningsPoolForRound(address,uint256)") {
			result = fmt.Sprintf("0x%064x%s", 1, strings.Repeat(fmt.Sprintf("%064x", 0), 4))
		}
		if selector("transcoderToRewardCaller(address)") {
			if common.HexToAddress(call.Input[len(call.Input)-40:]) == f.LookupError {
				failure = "reward caller lookup unavailable"
			}
			result = fmt.Sprintf("0x%064x", f.RewardCaller.Bytes())
		}
		if selector("getNextTranscoderInPool(address)") {
			result = fmt.Sprintf("0x%064x", 0)
		}
		if selector("usedTickets(bytes32)") {
			hash := common.HexToHash("0x" + call.Input[10:])
			Used := f.Used[hash]
			// Finalized reads use an EIP-1898 canonical hash, not the moving latest tag.
			if finalized {
				Used = false
			}
			result = fmt.Sprintf("0x%064x", 0)
			if Used {
				result = fmt.Sprintf("0x%064x", 1)
			}
		}
	case "eth_chainId":
		result = "0x1"
	case "eth_getBalance":
		result = "0x100000000000000000"
	case "eth_getBlockByNumber":
		var Block string
		_ = json.Unmarshal(request.Params[0], &Block)
		if Block == "latest" && f.SnapshotError {
			failure = "snapshot unavailable"
		}
		header := &types.Header{Number: big.NewInt(f.Block), Difficulty: new(big.Int), BaseFee: big.NewInt(100), Time: f.BlockTime}
		if Block == "0xa" {
			header = f.ReceiptHeader
		}
		if Block == "finalized" && !f.Finalized {
			header = &types.Header{Number: big.NewInt(9), Difficulty: new(big.Int), BaseFee: big.NewInt(100)}
		}
		result = header
	case "eth_estimateGas":
		f.GasEstimates++
		failure = f.PrepareError
		result = "0x5208"
	case "eth_maxPriorityFeePerGas":
		result = "0x3"
	case "eth_getTransactionCount":
		nonce := f.FinalizedNonce
		if string(request.Params[1]) != `"pending"` {
			f.FinalizedNonceReads++
			result = fmt.Sprintf("0x%x", nonce)
			if f.FinalizedNonceError {
				failure = "Finalized nonce lookup unavailable"
			}
			if f.FinalizedNonceNull {
				result = nil
			}
			break
		}
		for f.Pool[nonce] != nil {
			nonce++
		}
		if f.StaleNonce {
			nonce = f.StaleNonceValue
		}
		result = fmt.Sprintf("0x%x", nonce)
		f.NonceReads++
		if f.NonceBarrier != nil && f.NonceReads <= 2 {
			barrier = f.NonceBarrier
			if f.NonceReads == 2 {
				close(barrier)
			}
		}
	case "eth_sendRawTransaction":
		var encoded string
		_ = json.Unmarshal(request.Params[0], &encoded)
		raw, err := hex.DecodeString(strings.TrimPrefix(encoded, "0x"))
		if err != nil {
			failure = "bad raw transaction"
			break
		}
		tx := new(types.Transaction)
		if err := tx.UnmarshalBinary(raw); err != nil {
			failure = "bad transaction"
			break
		}
		f.Sent = append(f.Sent, tx)
		if f.OnSend != nil {
			f.OnSend(tx)
		}
		if tx.Nonce() < f.FinalizedNonce {
			failure = "nonce too low"
			break
		}
		if f.RejectNext || len(f.Sent) == f.RejectSend {
			f.RejectNext = false
			failure = "insufficient funds"
			break
		}
		old := f.Pool[tx.Nonce()]
		if old != nil && old.Hash() != tx.Hash() && (tx.GasFeeCap().Cmp(old.GasFeeCap()) <= 0 || tx.GasTipCap().Cmp(old.GasTipCap()) <= 0) {
			failure = "replacement transaction underpriced"
			break
		}
		f.Pool[tx.Nonce()] = tx
		result = tx.Hash().Hex()
		if f.MineAfter > 0 && len(f.Sent) >= f.MineAfter {
			f.MineLocked(tx, true)
		}
		if f.LoseNextResponse {
			f.LoseNextResponse = false
			f.Mu.Unlock()
			http.Error(w, "lost response", http.StatusServiceUnavailable)
			return
		}
	case "eth_getTransactionReceipt":
		var hash common.Hash
		_ = json.Unmarshal(request.Params[0], &hash)
		result = f.Receipts[hash]
		if f.Receipts[hash] != nil && f.ReceiptMissingStatus {
			encoded, _ := json.Marshal(result)
			var fields map[string]any
			_ = json.Unmarshal(encoded, &fields)
			delete(fields, "status")
			result = fields
		}
		if f.ReceiptMissing {
			result = nil
		}
		if f.ReceiptError {
			failure = "receipt lookup unavailable"
		}
	case "eth_getTransactionByHash":
		var hash common.Hash
		_ = json.Unmarshal(request.Params[0], &hash)
		result = nil
		for _, tx := range f.Sent {
			pending := f.Pool[tx.Nonce()]
			if tx.Hash() == hash && (f.Receipts[hash] != nil || (pending != nil && pending.Hash() == hash)) {
				encoded, _ := json.Marshal(tx)
				var fields map[string]any
				_ = json.Unmarshal(encoded, &fields)
				if receipt := f.Receipts[hash]; receipt != nil {
					fields["blockNumber"] = "0xa"
					fields["blockHash"] = f.ReceiptHeader.Hash()
				}
				result = fields
				break
			}
		}
	default:
		failure = "unexpected RPC " + request.Method
	}
	f.Mu.Unlock()
	if barrier != nil {
		select {
		case <-barrier:
		case <-r.Context().Done():
			return
		}
	}
	response := map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result}
	if failure != "" {
		delete(response, "result")
		response["error"] = map[string]any{"code": -32000, "message": failure}
	}
	_ = json.NewEncoder(w).Encode(response)
}
func (f *RedemptionRPC) MineLocked(tx *types.Transaction, success bool) {
	status := uint64(0)
	if success {
		status = 1
	}
	f.Receipts[tx.Hash()] = &types.Receipt{TxHash: tx.Hash(), Status: status, BlockNumber: big.NewInt(10), BlockHash: f.ReceiptHeader.Hash(), Logs: []*types.Log{}}
	if success && f.OnMine != nil {
		f.OnMine(tx)
	}
	if success {
		for hash, randomness := range f.Tickets {
			if strings.Contains(hex.EncodeToString(tx.Data()), hex.EncodeToString(randomness[:])) {
				f.Used[hash] = true
			}
		}
	}
}
func (f *RedemptionRPC) Transactions() []*types.Transaction {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return append([]*types.Transaction(nil), f.Sent...)
}
func (f *RedemptionRPC) Mine(tx *types.Transaction, success bool) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	f.MineLocked(tx, success)
}
