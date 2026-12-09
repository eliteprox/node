package eth

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/livepeer/node/internal/test"
	"github.com/stretchr/testify/require"
)

var arbitrumTestPayer = common.HexToAddress("0x11")

func newArbitrumTestObserver(t *testing.T) (*test.ChainRPC, *PaymentObserver, *time.Time) {
	t.Helper()
	f, o, now := newTestObserver(t)
	o.recipient = common.HexToAddress("0x22")
	f.Update(func(s *test.ChainState) {
		s.ChainID, s.Multicall = 42161, o.chain.Contracts.abis["multicall3"]
	})
	require.NoError(t, o.chain.Contracts.RPC.CheckChainID(t.Context(), big.NewInt(42161)))
	return f, o, now
}

func advanceArbitrum(f *test.ChainRPC, now time.Time, blocks int) {
	for range blocks {
		advanceObserver(f, now)
	}
}

func TestArbitrumObserverBudget(t *testing.T) {
	for _, tc := range []struct {
		name, cache, bloom string
		gap, logs          int
	}{
		{"idle", "", "", 20, 0}, {"warm", "valid", "", 20, 1},
		{"idle-at-limit", "", "", 128, 0}, {"warm-at-limit", "valid", "", 128, 1},
		{"failed-entry", "invalid", "", 20, 0},
		{"bloom-miss", "valid", "empty", 1, 0}, {"bloom-hit", "valid", "positive", 1, 1},
		{"past-limit", "valid", "", 129, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, o, now := newArbitrumTestObserver(t)
			var balances []int64
			o.ObserveRedeemerBalance(common.HexToAddress("0x33"), func(balance *big.Int) { balances = append(balances, balance.Int64()) })
			require.NoError(t, o.refresh(t.Context()))
			var held SenderInfo
			switch tc.cache {
			case "valid":
				held = readArbitrumPayer(t, o, arbitrumTestPayer)
			case "invalid":
				f.Update(func(s *test.ChainState) { s.Fail = "TicketBroker.getSenderInfo" })
				_, err := o.senderInfo(t.Context(), arbitrumTestPayer, o.recipient)
				require.Error(t, err)
				require.Equal(t, 1, o.Status().PayerEntries)
			}
			if tc.gap == 20 || tc.gap == 128 {
				*now = now.Add(time.Minute)
			}
			advanceArbitrum(f, *now, tc.gap)
			f.Update(func(s *test.ChainState) {
				payerHistoryBloom(s, tc.bloom)
				s.GasBalance = 17
				s.RoundStartBlock, s.RoundLength = 25, 155
				if tc.gap == 129 {
					s.Deposit = 0
				}
			})
			f.Reset()
			require.NoError(t, o.refresh(t.Context()))
			require.Equal(t, big.NewInt(25), o.current.CurrentRoundStartBlock)
			require.Equal(t, big.NewInt(155), o.current.RoundLength)
			require.Equal(t, big.NewInt(490), o.current.TicketRedemptionDeadline(5))
			stats := f.Stats()
			require.Equal(t, tc.logs, stats.Calls["eth_getLogs"])
			if tc.gap == 129 {
				require.Zero(t, stats.Calls["Multicall3.aggregate3"])
				require.Equal(t, 3, stats.Calls["eth_getBlockByNumber"])
				require.ErrorIs(t, held.Snapshot.Validate(), ErrObservationUnavailable)
				require.Zero(t, readArbitrumPayer(t, o, arbitrumTestPayer).Deposit.Sign())
				return
			}
			if tc.name == "bloom-hit" {
				require.Equal(t, f.State().Hash, stats.LogBlockHash)
			}
			require.Equal(t, 2+tc.logs, stats.RoundTrips)
			require.Equal(t, 1, stats.Calls["eth_getBlockByNumber"])
			require.Equal(t, 1, stats.Calls["Multicall3.aggregate3"])
			if tc.gap > 1 {
				require.Equal(t, []int64{1, 17}, balances, "a due balance fits in the aggregate")
			} else {
				require.Equal(t, []int64{1}, balances)
			}
			require.Equal(t, f.State().Hash, o.current.BlockHash)
			require.EqualValues(t, f.State().L1Block, o.current.Block.Uint64())
			if tc.cache == "valid" {
				require.Equal(t, held.Deposit, readArbitrumPayer(t, o, arbitrumTestPayer).Deposit)
				require.Equal(t, stats, f.Stats(), "unchanged payer stays warm")
			}
		})
	}
}

func readArbitrumPayer(t *testing.T, o *PaymentObserver, payer common.Address) SenderInfo {
	t.Helper()
	info, err := o.senderInfo(t.Context(), payer, o.recipient)
	require.NoError(t, err)
	return info
}

func TestArbitrumObserverPayerRange(t *testing.T) {
	for _, tc := range []struct {
		name           string
		block, rereads int
	}{
		{"first", 1, 1}, {"middle", 8, 1}, {"head", 20, 1},
		{"broken-log", 8, 2}, {"bad-address", 8, 2}, {"wrong-emitter", 8, 2},
		{"unrelated-pair", 8, 0}, {"failed-query", 0, 2}, {"anchor-replaced", 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, o, now := newArbitrumTestObserver(t)
			payer, other := common.HexToAddress("0x11"), common.HexToAddress("0x12")
			held := warmPayer(t, o, payer, o.recipient)
			readArbitrumPayer(t, o, other)
			if tc.name == "anchor-replaced" {
				f.Update(func(s *test.ChainState) { s.Hash = common.HexToHash("0xdead") })
			}
			advanceArbitrum(f, *now, tc.block)
			if tc.block != 0 {
				f.Update(func(s *test.ChainState) {
					broker := o.chain.Contracts.abis["ticketBroker"]
					log := types.Log{Address: s.Contracts["TicketBroker"], BlockHash: s.Hash, BlockNumber: s.Number,
						Topics: []common.Hash{broker.Events["Withdrawal"].ID, common.BytesToHash(payer.Bytes())}}
					switch tc.name {
					case "broken-log":
						log.Topics = log.Topics[:1]
					case "bad-address":
						log.Topics[1][0] = 1
					case "wrong-emitter":
						log.Address = s.Contracts["BondingManager"]
					case "unrelated-pair":
						log.Topics = []common.Hash{broker.Events["ParameterUpdate"].ID}
					}
					s.Logs = []types.Log{log}
				})
			}
			advanceArbitrum(f, *now, 20-tc.block)
			f.Update(func(s *test.ChainState) {
				if tc.rereads != 0 {
					s.Deposit = 0
				}
				if tc.name == "failed-query" {
					s.Fail = "eth_getLogs"
				}
			})
			f.Reset()
			require.NoError(t, o.refresh(t.Context()))
			require.Equal(t, 3, f.Stats().RoundTrips)
			if tc.name == "anchor-replaced" {
				require.ErrorIs(t, held.Snapshot.Validate(), ErrObservationUnavailable)
			}
			funds := readArbitrumPayer(t, o, payer)
			require.Equal(t, tc.rereads != 0, funds.Deposit.Sign() == 0)
			if tc.rereads != 0 {
				require.Equal(t, 1, f.Stats().Calls["TicketBroker.getSenderInfo"])
			}
			readArbitrumPayer(t, o, other)
			require.Equal(t, tc.rereads, f.Stats().Calls["TicketBroker.getSenderInfo"])
		})
	}
}

func TestArbitrumObserverReorg(t *testing.T) {
	for _, tc := range []struct {
		name, during  string
		gap           int
		replaceAnchor bool
	}{
		{"child-during-logs", "eth_getLogs", 1, false},
		{"parent-during-logs", "eth_getLogs", 1, true},
		{"parent-during-recovery", "Controller.getContract", 1, true},
		{"child-during-range", "eth_getLogs", 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, o, now := newArbitrumTestObserver(t)
			held := warmPayer(t, o, common.HexToAddress("0x11"), o.recipient)
			anchor := f.State()
			advanceArbitrum(f, *now, tc.gap)
			candidate := f.State()
			f.Update(func(s *test.ChainState) {
				if tc.during == "Controller.getContract" {
					s.Fail = "Multicall3.aggregate3"
				}
				s.Before = atArbitrumRPC(f, tc.during, 1, func(context.Context) {
					require.NoError(t, held.Snapshot.Validate())
					if tc.replaceAnchor {
						anchor.Hash = common.HexToHash("0xdead")
						f.Update(func(s *test.ChainState) { *s = anchor })
					}
					f.Update(func(s *test.ChainState) {
						*s = candidate
						s.Hash = common.HexToHash("0xbeef")
						if tc.replaceAnchor {
							s.Parent = anchor.Hash
						}
					})
				})
			})
			f.Reset()
			require.Error(t, o.refresh(t.Context()), "candidate was orphaned during verification")
			require.Equal(t, held.Snapshot.BlockHash, o.current.BlockHash)
			if tc.replaceAnchor {
				require.ErrorIs(t, held.Snapshot.Validate(), ErrObservationUnavailable)
			} else {
				require.NoError(t, held.Snapshot.Validate())
			}
		})
	}
}

func TestArbitrumObserverRebuildsAfterHistoricalHeaderExpires(t *testing.T) {
	f, o, now := newArbitrumTestObserver(t)
	held := warmPayer(t, o, arbitrumTestPayer, o.recipient)
	f.ForgetHeader(held.Snapshot.BlockHash)
	advanceArbitrum(f, *now, 129)
	require.Error(t, o.refresh(t.Context()))
	require.NoError(t, held.Snapshot.Validate())
	*now = now.Add(o.maxAge)
	advanceObserver(f, *now)
	f.Update(func(s *test.ChainState) { s.Deposit = 0 })
	require.NoError(t, o.refresh(t.Context()))
	require.ErrorIs(t, held.Snapshot.Validate(), ErrObservationUnavailable)
	funds := readArbitrumPayer(t, o, arbitrumTestPayer)
	require.Zero(t, funds.Deposit.Sign())
	require.Equal(t, f.State().Hash, funds.Snapshot.BlockHash)
}

func atArbitrumRPC(f *test.ChainRPC, method string, call int, do func(context.Context)) func(context.Context, string) {
	return func(ctx context.Context, name string) {
		if name == method && f.Stats().Calls[method] == call {
			do(ctx)
		}
	}
}

func TestArbitrumObserverPinnedFallback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		update  func(*test.ChainState)
		headers int
	}{
		{"round", func(s *test.ChainState) { s.Round, s.CurrentRound, s.RoundStartBlock = 6, 6, 60 }, 2},
		{"controller", func(s *test.ChainState) { s.Contracts["TicketBroker"] = common.HexToAddress("0xb0") }, 2},
		{"aggregate", func(s *test.ChainState) { s.Fail = "Multicall3.aggregate3" }, 3},
		{"anchor", func(s *test.ChainState) { s.Fail = "ArbSys.arbBlockHash" }, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, o, now := newArbitrumTestObserver(t)
			if tc.name == "round" {
				f.Update(func(s *test.ChainState) { s.RoundLength = 60 })
			}
			held := warmPayer(t, o, arbitrumTestPayer, o.recipient)
			advanceArbitrum(f, *now, 20)
			f.Update(func(s *test.ChainState) {
				tc.update(s)
				s.Deposit = 0
				s.Before = atArbitrumRPC(f, "eth_getBlockByNumber", tc.headers, func(context.Context) {
					require.NoError(t, held.Snapshot.Validate(), "retain the old view through the final lookup")
				})
			})
			f.Reset()
			require.NoError(t, o.refresh(t.Context()))
			calls := f.Stats().Calls
			require.Equal(t, 1, calls["Multicall3.aggregate3"])
			require.Equal(t, 3, calls["Controller.getContract"])
			require.Equal(t, tc.headers, calls["eth_getBlockByNumber"])
			require.EqualValues(t, f.State().Round, o.current.Round.Uint64())
			require.Equal(t, f.State().Contracts["TicketBroker"], o.current.addresses.broker)
			if tc.headers == 3 {
				require.ErrorIs(t, held.Snapshot.Validate(), ErrObservationUnavailable)
			} else {
				require.NoError(t, held.Snapshot.Validate())
			}
			require.Zero(t, readArbitrumPayer(t, o, arbitrumTestPayer).Deposit.Sign())
		})
	}
}

func TestArbitrumObserverCancellationRetainsView(t *testing.T) {
	for _, tc := range []struct {
		name, method  string
		call, headers int
	}{
		{"logs", "eth_getLogs", 1, 1}, {"aggregate", "Multicall3.aggregate3", 1, 1},
		{"retained-header", "eth_getBlockByNumber", 2, 2}, {"canonical-header", "eth_getBlockByNumber", 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, o, now := newArbitrumTestObserver(t)
			held := warmPayer(t, o, arbitrumTestPayer, o.recipient)
			advanceArbitrum(f, *now, 20)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f.Update(func(s *test.ChainState) {
				if tc.headers > 1 {
					s.Fail = "Multicall3.aggregate3"
				}
				s.Before = atArbitrumRPC(f, tc.method, tc.call, func(request context.Context) {
					cancel()
					<-request.Done()
				})
			})
			f.Reset()
			require.ErrorIs(t, o.refresh(ctx), context.Canceled)
			require.NoError(t, held.Snapshot.Validate())
			require.Equal(t, tc.headers, f.Stats().Calls["eth_getBlockByNumber"])
		})
	}
}

func TestPinnedBalanceSampleRespectsPollingInterval(t *testing.T) {
	f, o, _ := newArbitrumTestObserver(t)
	o.interval = 30 * time.Millisecond
	o.ObserveRedeemerBalance(common.HexToAddress("0x33"), func(*big.Int) { t.Error("a canceled sample must leave the gauge alone") })
	f.Update(func(s *test.ChainState) {
		s.Before = atArbitrumRPC(f, "eth_getBalance", 1, func(ctx context.Context) { <-ctx.Done() })
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.NoError(t, o.refresh(ctx))
	require.NoError(t, ctx.Err(), "the balance sample should expire before the refresh context")
	require.True(t, o.Status().Healthy)
	require.Equal(t, 1, f.Stats().Calls["eth_getBalance"])
}

func TestArbitrumSnapshotOptionalReads(t *testing.T) {
	f, o, now := newArbitrumTestObserver(t)
	var balances []int64
	o.ObserveRedeemerBalance(common.HexToAddress("0x33"), func(balance *big.Int) {
		balances = append(balances, balance.Int64())
	})
	require.NoError(t, o.refresh(t.Context()))
	advanceObserver(f, *now)
	f.Update(func(s *test.ChainState) { s.Fail = "BondingManager.isActiveTranscoder" })
	f.Reset()
	require.NoError(t, o.refresh(t.Context()))
	require.True(t, o.Status().Healthy)
	require.True(t, o.Status().RecipientFailed)
	require.Equal(t, 2, f.Stats().RoundTrips)

	*now = now.Add(time.Minute)
	advanceObserver(f, *now)
	f.Update(func(s *test.ChainState) { s.Fail = "Multicall3.getEthBalance" })
	f.Reset()
	require.NoError(t, o.refresh(t.Context()))
	require.True(t, o.Status().RecipientActive)
	require.Equal(t, []int64{1}, balances, "retain the last successful sample")
	require.Equal(t, 2, f.Stats().RoundTrips)
}

func TestArbitrumSnapshotRequiresRoundTiming(t *testing.T) {
	f, o, now := newArbitrumTestObserver(t)
	require.NoError(t, o.refresh(t.Context()))
	previous := o.current.BlockHash
	for _, tt := range []struct {
		name   string
		update func(*test.ChainState)
	}{
		{"missing timing", func(s *test.ChainState) { s.Fail = "RoundsManager.roundLength" }},
		{"inconsistent timing", func(s *test.ChainState) { s.Fail, s.RoundLength = "", s.L1Block }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			advanceObserver(f, *now)
			f.Update(tt.update)
			f.Reset()
			require.Error(t, o.refresh(t.Context()))
			require.Equal(t, 1, f.Stats().Calls["Multicall3.aggregate3"])
			require.Equal(t, previous, o.current.BlockHash)
		})
	}
}

func TestArbitrumObserverInvalidatesEarlierTicketSchedules(t *testing.T) {
	f, o, now := newArbitrumTestObserver(t)
	f.Update(func(s *test.ChainState) { s.RoundLength = 100 })
	require.NoError(t, o.refresh(t.Context()))
	initial, err := o.Snapshot(t.Context())
	require.NoError(t, err)

	advanceObserver(f, *now)
	f.Update(func(s *test.ChainState) {
		s.L1Block, s.RoundStartBlock, s.Round, s.CurrentRound = 100, 100, 6, 6
	})
	require.NoError(t, o.refresh(t.Context()))
	require.NoError(t, initial.Validate(), "the round transition preserves the deadline")
	held, err := o.Snapshot(t.Context())
	require.NoError(t, err)

	checkSchedule := func(update func(*test.ChainState), deadline int64) {
		t.Helper()
		advanceObserver(f, *now)
		f.Update(update)
		require.NoError(t, o.refresh(t.Context()))
		require.ErrorIs(t, held.Validate(), ErrObservationUnavailable)
		held, err = o.Snapshot(t.Context())
		require.NoError(t, err)
		require.Equal(t, big.NewInt(deadline), held.TicketRedemptionDeadline(6))
	}
	checkSchedule(func(s *test.ChainState) { s.RoundLength = 50 }, 250)
	checkSchedule(func(s *test.ChainState) {
		call := test.ChainCall{To: s.Contracts["TicketBroker"], Function: "TicketBroker.ticketValidityPeriod"}
		s.Results = map[test.ChainCall]string{call: "0x" + word(2)}
	}, 200)
	checkSchedule(func(s *test.ChainState) { s.RoundStartBlock = 99 }, 199)
}

func TestArbitrumObserverColdReadDuringSkippedLogs(t *testing.T) {
	f, o, now := newArbitrumTestObserver(t)
	require.NoError(t, o.refresh(t.Context()))
	prior := o.current.BlockHash
	advanceArbitrum(f, *now, 20)
	aggregate, payer := make(chan struct{}), make(chan struct{})
	publish, finish := make(chan struct{}), make(chan struct{})
	pause := func(ctx context.Context, entered, release chan struct{}) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	f.Update(func(s *test.ChainState) {
		s.Deposit = 0
		atAggregate := atArbitrumRPC(f, "Multicall3.aggregate3", 1, func(ctx context.Context) { pause(ctx, aggregate, publish) })
		atPayer := atArbitrumRPC(f, "TicketBroker.getSenderInfo", 1, func(ctx context.Context) { pause(ctx, payer, finish) })
		s.Before = func(ctx context.Context, method string) { atAggregate(ctx, method); atPayer(ctx, method) }
	})
	f.Reset()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	wait := func(entered chan struct{}) {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("RPC did not start")
		}
	}
	published := make(chan error, 1)
	go func() { published <- o.refresh(ctx) }()
	wait(aggregate)
	failed := make(chan error, 1)
	var original SenderInfo
	go func() {
		var err error
		original, err = o.senderInfo(ctx, arbitrumTestPayer, o.recipient)
		failed <- err
	}()
	wait(payer)
	close(publish)
	require.NoError(t, <-published)
	fresh := readArbitrumPayer(t, o, arbitrumTestPayer)
	require.Zero(t, fresh.Deposit.Sign())
	require.Equal(t, f.State().Hash, fresh.Snapshot.BlockHash)
	close(finish)
	require.NoError(t, <-failed)
	require.Positive(t, original.Deposit.Sign())
	require.Equal(t, prior, original.Snapshot.BlockHash)
	require.Zero(t, readArbitrumPayer(t, o, arbitrumTestPayer).Deposit.Sign(), "the old read cannot update the cache")
	require.Zero(t, f.Stats().Calls["eth_getLogs"])
}
