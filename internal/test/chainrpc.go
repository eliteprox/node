package test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/stretchr/testify/require"
)

// Adapted from BlueClawNetwork/livepeer-node internal/test/chainrpc.go,
// 285eda984d7cce4e3030ef0510d63ae142534dd7, by Mike Zupper (MIT; see LICENSE).
// ChainRPC serves payment reads at canonical blocks. Other tests
// can extend this fixture without duplicating the payment RPC protocol.
type ChainRPC struct {
	URL        string
	Controller common.Address
	mu         sync.Mutex
	stats      ChainRPCStats
	state      ChainState
	history    map[common.Hash]ChainState
}

type ChainState struct {
	Number, L1Block, Timestamp                 uint64
	ChainID                                    uint64
	Hash, Parent, RoundHash                    common.Hash
	Round, CurrentRound                        uint64
	RoundStartBlock, RoundLength               uint64
	Payer, Recipient                           common.Address
	RedemptionWallet                           common.Address
	Activation, Deactivation                   uint64
	OmitL1, OmitTimestamp                      bool
	Fail                                       string
	Before                                     func(context.Context, string)
	Contracts                                  map[string]common.Address
	Results                                    map[ChainCall]string
	Logs                                       []types.Log
	LogsBloom                                  any
	Deposit, Reserve, Claimable, WithdrawRound uint64
	GasBalance                                 uint64
	FailPayer                                  common.Address
	Multicall                                  *abi.ABI
}

type ChainCall struct {
	To       common.Address
	Function string
}

type ChainRPCStats struct {
	RoundTrips   int
	Calls        map[string]int
	LogAddresses []common.Address
	LogBlockHash common.Hash
}

func NewChainRPC(t testing.TB) *ChainRPC {
	t.Helper()
	c := &ChainRPC{Controller: common.HexToAddress("0xc001"), stats: ChainRPCStats{Calls: map[string]int{}}}
	c.state = ChainState{Number: 0x100000, L1Block: 50, Timestamp: uint64(time.Now().Unix()), Hash: common.HexToHash("0xabcd"), RoundHash: common.HexToHash("0x1234"), Round: 5, CurrentRound: 5, Deactivation: ^uint64(0)}
	c.state.RoundLength = 1 << 32
	c.state.Deposit, c.state.Reserve, c.state.Claimable = 1e18, 1e18, 1e18
	c.state.GasBalance = 1
	word := func(value string) string { return strings.Repeat("0", 64-len(value)) + value }
	contractNames := map[string]string{}
	c.state.Contracts = map[string]common.Address{}
	for name, address := range map[string]string{"RoundsManager": "a1", "BondingManager": "a2", "TicketBroker": "a3"} {
		contractNames[hex.EncodeToString(crypto.Keccak256([]byte(name)))] = name
		c.state.Contracts[name] = common.HexToAddress(address)
	}
	c.history = map[common.Hash]ChainState{c.state.Hash: c.state}
	methods := map[string]string{}
	for signature, name := range map[string]string{
		"getContract(bytes32)": "Controller.getContract", "lastInitializedRound()": "RoundsManager.lastInitializedRound",
		"currentRound()":             "RoundsManager.currentRound",
		"currentRoundStartBlock()":   "RoundsManager.currentRoundStartBlock",
		"roundLength()":              "RoundsManager.roundLength",
		"blockHashForRound(uint256)": "RoundsManager.blockHashForRound", "isActiveTranscoder(address)": "BondingManager.isActiveTranscoder",
		"isRegisteredTranscoder(address)": "BondingManager.isRegisteredTranscoder",
		"getSenderInfo(address)":          "TicketBroker.getSenderInfo", "claimableReserve(address,address)": "TicketBroker.claimableReserve",
		"ticketValidityPeriod()":             "TicketBroker.ticketValidityPeriod",
		"usedTickets(bytes32)":               "TicketBroker.usedTickets",
		"description()":                      "PriceFeed.description",
		"aggregate3((address,bool,bytes)[])": "Multicall3.aggregate3",
		"getEthBalance(address)":             "Multicall3.getEthBalance",
		"arbBlockHash(uint256)":              "ArbSys.arbBlockHash",
		"redeemWinningTicket((address,address,uint256,uint256,uint256,bytes32,bytes),bytes,uint256)": "TicketBroker.redeemWinningTicket",
	} {
		methods[hex.EncodeToString(crypto.Keccak256([]byte(signature))[:4])] = name
	}
	type contractInput struct {
		Input string
		To    common.Address
	}
	contractResult := func(state ChainState, call contractInput, name string) (string, bool) {
		var result string
		switch name {
		case "Controller.getContract":
			require.Equal(t, c.Controller, call.To)
			require.Contains(t, contractNames, call.Input[10:])
			result = "0x" + word(state.Contracts[contractNames[call.Input[10:]]].Hex()[2:])
		case "RoundsManager.lastInitializedRound":
			result = "0x" + word(quantity(state.Round)[2:])
		case "TicketBroker.ticketValidityPeriod":
			result = "0x" + word("3")
		case "RoundsManager.currentRound":
			result = "0x" + word(quantity(state.CurrentRound)[2:])
		case "RoundsManager.currentRoundStartBlock":
			result = "0x" + word(quantity(state.RoundStartBlock)[2:])
		case "RoundsManager.roundLength":
			result = "0x" + word(quantity(state.RoundLength)[2:])
		case "RoundsManager.blockHashForRound":
			result = state.RoundHash.Hex()
			if call.Input[10:] != word(quantity(state.Round)[2:]) {
				result = (common.Hash{}).Hex()
			}
		case "ArbSys.arbBlockHash":
			require.Equal(t, common.HexToAddress("0x64"), call.To)
			height, err := hexutil.DecodeUint64("0x" + strings.TrimLeft(call.Input[10:], "0"))
			require.NoError(t, err)
			result = c.ancestor(state, height).Hex()
		case "Multicall3.getEthBalance":
			result = "0x" + word(quantity(state.GasBalance)[2:])
		case "BondingManager.isRegisteredTranscoder":
			require.Equal(t, word(hex.EncodeToString(state.RedemptionWallet.Bytes())), call.Input[10:])
			result = "0x" + word("0")
		case "BondingManager.isActiveTranscoder":
			result = "0x" + word("0")
			if state.RedemptionWallet != (common.Address{}) && common.HexToAddress(call.Input[10:]) == state.RedemptionWallet {
				break
			}
			if state.Recipient != (common.Address{}) {
				require.Equal(t, word(hex.EncodeToString(state.Recipient.Bytes())), call.Input[10:])
			}
			if state.Activation <= state.CurrentRound && state.CurrentRound < state.Deactivation {
				result = "0x" + word("1")
			}
		case "TicketBroker.getSenderInfo":
			if state.Payer != (common.Address{}) {
				require.Equal(t, word(hex.EncodeToString(state.Payer.Bytes())), call.Input[10:])
			}
			if state.FailPayer != (common.Address{}) && common.HexToAddress(call.Input[10:74]) == state.FailPayer {
				return "", false
			}
			result = "0x" + word(quantity(state.Deposit)[2:]) + word(quantity(state.WithdrawRound)[2:]) + word(quantity(state.Reserve)[2:]) + word("0")
		case "TicketBroker.claimableReserve":
			if state.Payer != (common.Address{}) {
				require.Equal(t, word(hex.EncodeToString(state.Payer.Bytes()))+word(hex.EncodeToString(state.Recipient.Bytes())), call.Input[10:])
			}
			result = "0x" + word(quantity(state.Claimable)[2:])
		case "TicketBroker.usedTickets":
			result = "0x" + word("0")
		case "TicketBroker.redeemWinningTicket":
			result = "0x"
		default:
			t.Errorf("unexpected payment contract call")
		}
		if override, ok := state.Results[ChainCall{call.To, name}]; ok {
			result = override
		}
		return result, true
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ID     json.RawMessage
			Method string
			Params []json.RawMessage
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		name := request.Method
		var call contractInput
		if name == "eth_call" {
			require.Len(t, request.Params, 2)
			require.NoError(t, json.Unmarshal(request.Params[0], &call))
			require.GreaterOrEqual(t, len(call.Input), 10)
			name = methods[call.Input[2:10]]
		}
		c.mu.Lock()
		c.stats.RoundTrips++
		c.stats.Calls[name]++
		before := c.state.Before
		c.mu.Unlock()
		if before != nil {
			before(r.Context(), name)
		}
		state := c.State()
		fail := func() {
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "error": map[string]any{"code": -32000}})
		}
		if state.Fail == name || state.Fail == request.Method {
			fail()
			return
		}
		var result any
		switch request.Method {
		case "eth_getLogs":
			var query struct {
				BlockHash common.Hash
				Address   []common.Address
				FromBlock hexutil.Uint64
				ToBlock   hexutil.Uint64
				Topics    [][]common.Hash
			}
			require.NoError(t, json.Unmarshal(request.Params[0], &query))
			logs := []types.Log{}
			c.mu.Lock()
			if _, ok := c.history[query.BlockHash]; query.BlockHash != (common.Hash{}) && !ok {
				c.mu.Unlock()
				fail()
				return
			}
			c.stats.LogAddresses = query.Address
			c.stats.LogBlockHash = query.BlockHash
			for _, frame := range c.history {
				if query.BlockHash != (common.Hash{}) {
					if frame.Hash != query.BlockHash {
						continue
					}
				} else if frame.Number < uint64(query.FromBlock) || frame.Number > uint64(query.ToBlock) {
					continue
				}
				for _, log := range frame.Logs {
					if log.BlockHash == frame.Hash && slices.Contains(query.Address, log.Address) &&
						(len(query.Topics) == 0 || (len(log.Topics) > 0 && slices.Contains(query.Topics[0], log.Topics[0]))) {
						logs = append(logs, log)
					}
				}
			}
			c.mu.Unlock()
			result = logs
		case "eth_chainId":
			result = quantity(state.ChainID)
		case "eth_getBalance":
			result = quantity(state.GasBalance)
		case "eth_getBlockByNumber":
			var ref string
			require.NoError(t, json.Unmarshal(request.Params[0], &ref))
			if ref != "latest" && ref != "finalized" {
				var ok bool
				state, ok = c.stateAt(ref)
				if !ok {
					break
				}
			}
			header := map[string]any{"number": quantity(state.Number), "hash": state.Hash, "parentHash": state.Parent}
			if state.LogsBloom != nil {
				header["logsBloom"] = state.LogsBloom
			}
			if !state.OmitTimestamp {
				header["timestamp"] = quantity(state.Timestamp)
			}
			if !state.OmitL1 {
				header["l1BlockNumber"] = quantity(state.L1Block)
			}
			result = header
		case "eth_call":
			directRead := (name == "Controller.getContract" || name == "TicketBroker.usedTickets") && string(request.Params[1]) == `"latest"`
			simulation := name == "TicketBroker.redeemWinningTicket" && string(request.Params[1]) == `"pending"`
			if !directRead && !simulation {
				var ref map[string]any
				require.NoError(t, json.Unmarshal(request.Params[1], &ref), "%s block reference %s", name, request.Params[1])
				require.Equal(t, true, ref["requireCanonical"])
				var ok bool
				state, ok = c.stateAt(ref["blockHash"].(string))
				if !ok {
					fail()
					return
				}
			}
			if name == "Multicall3.aggregate3" {
				require.NotNil(t, state.Multicall)
				require.Equal(t, common.HexToAddress("0xcA11bde05977b3631167028862bE2a173976CA11"), call.To)
				type subcall struct {
					Target       common.Address
					AllowFailure bool
					CallData     []byte
				}
				type subresult struct {
					Success    bool
					ReturnData []byte
				}
				method := state.Multicall.Methods["aggregate3"]
				payload, err := hex.DecodeString(call.Input[10:])
				require.NoError(t, err)
				args, err := method.Inputs.Unpack(payload)
				require.NoError(t, err)
				calls := *abi.ConvertType(args[0], new([]subcall)).(*[]subcall)
				results := make([]subresult, len(calls))
				for i, sub := range calls {
					require.True(t, sub.AllowFailure)
					require.GreaterOrEqual(t, len(sub.CallData), 4)
					function := methods[hex.EncodeToString(sub.CallData[:4])]
					if state.Fail == function {
						continue
					}
					data, ok := contractResult(state, contractInput{hexutil.Encode(sub.CallData), sub.Target}, function)
					if !ok {
						continue
					}
					decoded, err := hexutil.Decode(data)
					require.NoError(t, err)
					results[i] = subresult{true, decoded}
				}
				output, err := method.Outputs.Pack(results)
				require.NoError(t, err)
				result = hexutil.Encode(output)
				break
			}
			value, ok := contractResult(state, call, name)
			if !ok {
				fail()
				return
			}
			result = value
		default:
			t.Errorf("unexpected payment RPC method %q", request.Method)
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result}))
	}))
	t.Cleanup(server.Close)
	c.URL = server.URL
	return c
}

func (c *ChainRPC) State() ChainState {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.state
	s.Contracts, s.Results = maps.Clone(s.Contracts), maps.Clone(s.Results)
	return s
}

func (c *ChainRPC) Update(update func(*ChainState)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.Contracts = maps.Clone(c.state.Contracts)
	c.state.Results = maps.Clone(c.state.Results)
	update(&c.state)
	for h, state := range c.history {
		if state.Number >= c.state.Number {
			delete(c.history, h)
		}
	}
	c.history[c.state.Hash] = c.state
}

func (c *ChainRPC) stateAt(ref string) (ChainState, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, state := range c.history {
		if ref == state.Hash.Hex() || ref == quantity(state.Number) {
			return state, true
		}
	}
	return ChainState{}, false
}

func (c *ChainRPC) ForgetHeader(hash common.Hash) {
	c.mu.Lock()
	delete(c.history, hash)
	c.mu.Unlock()
}

func (c *ChainRPC) ancestor(head ChainState, height uint64) common.Hash {
	c.mu.Lock()
	defer c.mu.Unlock()
	for head.Number > height {
		parent, ok := c.history[head.Parent]
		if !ok || parent.Number >= head.Number {
			return common.Hash{}
		}
		head = parent
	}
	if head.Number != height {
		return common.Hash{}
	}
	return head.Hash
}

func quantity(n uint64) string { return fmt.Sprintf("0x%x", n) }

func (c *ChainRPC) Stats() ChainRPCStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return ChainRPCStats{RoundTrips: c.stats.RoundTrips, Calls: maps.Clone(c.stats.Calls), LogAddresses: append([]common.Address(nil), c.stats.LogAddresses...), LogBlockHash: c.stats.LogBlockHash}
}

func (c *ChainRPC) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stats = ChainRPCStats{Calls: map[string]int{}}
}
