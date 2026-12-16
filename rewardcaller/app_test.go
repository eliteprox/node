package rewardcaller

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/j0sh/boa/pkg/boa"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/test"
	"github.com/livepeer/node/nodeconfig"
	"github.com/stretchr/testify/require"
)

var orchestrator = common.HexToAddress("0x1003")

type fakeChain struct {
	status map[common.Address]eth.RewardStatus
	err    error
	reward error
	calls  []common.Address
}

func (f *fakeChain) RewardStatus(_ context.Context, a common.Address) (eth.RewardStatus, error) {
	return f.status[a], f.err
}

func (f *fakeChain) Reward(_ context.Context, a common.Address) (common.Hash, error) {
	f.calls = append(f.calls, a)
	return common.HexToHash("0xabc"), f.reward
}

func TestPassOutcomes(t *testing.T) {
	wallet := common.HexToAddress("0x0100")
	ready := eth.RewardStatus{Round: big.NewInt(9), Initialized: true, Active: true, LastRewardRound: big.NewInt(8), RewardCaller: wallet}
	with := func(change func(*eth.RewardStatus)) eth.RewardStatus {
		s := ready
		change(&s)
		return s
	}
	for _, tc := range []struct {
		name    string
		status  eth.RewardStatus
		err     error
		reward  error
		outcome string
		calls   int
		stage   string
	}{
		{"rewards once per round", ready, nil, nil, outcomeRewarded, 1, ""},
		{"not authorized or revoked", with(func(s *eth.RewardStatus) { s.RewardCaller = common.HexToAddress("0x0200") }), nil, nil, outcomeUnauthorized, 0, ""},
		{"inactive", with(func(s *eth.RewardStatus) { s.Active = false }), nil, nil, outcomeInactive, 0, ""},
		{"already rewarded", with(func(s *eth.RewardStatus) { s.LastRewardRound = big.NewInt(9) }), nil, nil, outcomeAlreadyRewarded, 0, ""},
		{"round not initialized", with(func(s *eth.RewardStatus) { s.Initialized = false }), nil, nil, outcomeUninitialized, 0, ""},
		{"status unavailable", ready, errors.New("rpc down"), nil, outcomeFailed, 0, "status"},
		{"transaction pending", ready, nil, errPending, outcomePending, 1, ""},
		{"replacement skipped", ready, nil, stageError{"confirm", errNotNeeded}, outcomePending, 1, ""},
		{"transaction fails", ready, nil, stageError{"confirm", errors.New("transaction reverted")}, outcomeFailed, 1, "confirm"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeChain{status: map[common.Address]eth.RewardStatus{orchestrator: tc.status}, err: tc.err, reward: tc.reward}
			r := rewardOne(t.Context(), f, wallet, orchestrator)
			require.Equal(t, tc.outcome, r.Outcome)
			require.Len(t, f.calls, tc.calls)
			if tc.stage != "" {
				require.Equal(t, tc.stage, failureStage(r.Err))
			} else {
				require.NoError(t, r.Err)
			}
			if tc.outcome == outcomeRewarded {
				require.Equal(t, big.NewInt(8), r.LastRewardRound, "the gauge follows the round read on chain")
			}
		})
	}
}

func bindAddress(t *testing.T) boa.HTTPBind {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	var bind boa.HTTPBind
	require.NoError(t, bind.UnmarshalText([]byte(address)))
	return bind
}

func serviceParams(t *testing.T, f *test.RedemptionRPC) Params {
	t.Helper()
	file, password := test.WriteFixedKeystore(t)
	key, err := eth.OpenKeystoreFile(file, password)
	require.NoError(t, err)
	f.Mu.Lock()
	f.Wallet, f.RewardCaller = key.Address(), key.Address()
	f.OnMine = func(tx *types.Transaction) { f.LastRewardRound, f.FinalizedNonce = f.Round, tx.Nonce()+1 } // Runs under f.Mu.
	f.Mu.Unlock()
	rpc, err := url.Parse(f.Server.URL)
	require.NoError(t, err)
	id := uint64(1)
	controller := common.HexToAddress("0x1000")
	return Params{Settings: nodeconfig.Settings{Network: "test", DataDir: t.TempDir()}, MetricsListen: bindAddress(t), Orchestrators: []string{orchestrator.Hex()}, KeystoreFile: file, KeystorePasswordFile: password, RPCURL: rpc, ChainID: &id, Controller: &controller, PollInterval: time.Second, RewardTxTimeout: time.Second, RewardMaxTxReplacements: 1}
}

func TestValidateOrchestrators(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	for _, tc := range []struct {
		orchestrators []string
		error         string
	}{
		{nil, "at least one orchestrator"},
		{[]string{"not-an-address"}, "invalid orchestrator address"},
		{[]string{common.Address{}.Hex()}, "invalid orchestrator address"},
		{[]string{orchestrator.Hex(), orchestrator.Hex()}, "duplicate orchestrator"},
	} {
		p := serviceParams(t, f)
		p.Orchestrators = tc.orchestrators
		require.ErrorContains(t, p.Validate(), tc.error)
	}
	p := serviceParams(t, f)
	p.PollInterval = time.Millisecond
	require.ErrorContains(t, p.Validate(), "poll interval")
	require.NoError(t, serviceParams(t, f).Validate())
}

func TestServeRefusesWalletsThatControlStake(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*test.RedemptionRPC, *Params)
		error string
	}{
		{"registered orchestrator", func(f *test.RedemptionRPC, _ *Params) { f.Registered = true }, "registered or active as an orchestrator"},
		{"active orchestrator", func(f *test.RedemptionRPC, _ *Params) { f.WalletActive = true }, "registered or active as an orchestrator"},
		{"delegator", func(f *test.RedemptionRPC, _ *Params) { f.Bonded = 1 }, "bonded stake"},
		{"configured as an orchestrator", func(f *test.RedemptionRPC, p *Params) {
			p.Orchestrators = append(p.Orchestrators, f.Wallet.Hex())
		}, "is a configured orchestrator"},
		{"no orchestrator authorizes it", func(f *test.RedemptionRPC, _ *Params) { f.RewardCaller = common.HexToAddress("0x0200") }, "reward-caller set"},
		{"every lookup fails", func(f *test.RedemptionRPC, _ *Params) { f.LookupError = orchestrator }, "read reward callers"},
		{"wrong chain", func(_ *test.RedemptionRPC, p *Params) { *p.ChainID = 2 }, "chain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := test.NewRedemptionRPC(t)
			p := serviceParams(t, f)
			f.Mu.Lock()
			tc.setup(f, &p)
			f.Mu.Unlock()
			require.ErrorContains(t, Serve(t.Context(), p, io.Discard), tc.error)
			require.Empty(t, f.Transactions(), "refused wallets never sign")
		})
	}
}

func start(t *testing.T, p Params) *safeBuffer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	logs, done := new(safeBuffer), make(chan error, 1)
	go func() { done <- Serve(ctx, p, logs) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	return logs
}

func TestServeRewardLifecycle(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	p := serviceParams(t, f)
	f.Mu.Lock()
	f.MineAfter = 1 // Each reward lands when it is mined, not when it is sent.
	f.Mu.Unlock()
	logs := start(t, p)
	sent := func(n int) func() bool { return func() bool { return len(f.Transactions()) == n } }
	set := func(change func()) {
		f.Mu.Lock()
		defer f.Mu.Unlock()
		change()
	}
	require.Eventually(t, sent(1), 5*time.Second, 20*time.Millisecond, "logs: %s", logs.String())
	require.True(t, bytes.HasPrefix(f.Transactions()[0].Data(), rewardForTranscoder), "only delegated reward is sent")
	sender, err := types.Sender(types.LatestSignerForChainID(big.NewInt(1)), f.Transactions()[0])
	require.NoError(t, err)
	require.Equal(t, f.Wallet, sender)

	// The next poll sees the round rewarded and sends nothing.
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "outcome=already_rewarded") }, 5*time.Second, 20*time.Millisecond)
	require.Len(t, f.Transactions(), 1)
	set(func() { f.Round = 2 })
	require.Eventually(t, sent(2), 5*time.Second, 20*time.Millisecond, "logs: %s", logs.String())

	// A revoked orchestrator is skipped until it authorizes the wallet again.
	set(func() { f.RewardCaller, f.Round = common.HexToAddress("0x0200"), 3 })
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "outcome=unauthorized") }, 5*time.Second, 20*time.Millisecond)
	require.Len(t, f.Transactions(), 2)
	set(func() { f.RewardCaller = f.Wallet })
	require.Eventually(t, sent(3), 5*time.Second, 20*time.Millisecond, "logs: %s", logs.String())

	// Stake gained after startup only warns: the reward is still sent.
	set(func() { f.Bonded, f.Round = 1, 4 })
	require.Eventually(t, sent(4), 5*time.Second, 20*time.Millisecond, "logs: %s", logs.String())
	require.Contains(t, logs.String(), "error_kind=wallet_has_stake")
}

func TestServeStartsWhenAnotherLookupFails(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	p := serviceParams(t, f)
	broken := common.HexToAddress("0x1004")
	p.Orchestrators = []string{broken.Hex(), orchestrator.Hex()}
	f.Mu.Lock()
	f.LookupError = broken
	f.Mu.Unlock()
	logs := start(t, p)
	require.Eventually(t, func() bool {
		response, err := http.Get("http://" + p.MetricsListen.String() + "/readyz")
		if err != nil {
			return false
		}
		_ = response.Body.Close()
		return response.StatusCode == http.StatusOK
	}, 5*time.Second, 20*time.Millisecond, "logs: %s", logs.String())
	require.Contains(t, logs.String(), "authorization lookup failed")
}

func TestBroadcastPolicy(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	p := serviceParams(t, f)
	caller := newProtocol(t, p, 0)
	key, contracts := caller.key, caller.Contracts
	bonding, err := contracts.Resolve(t.Context(), "bondingManager")
	require.NoError(t, err)
	id := big.NewInt(1)
	policy := broadcastPolicy(contracts, id)
	sign := func(to common.Address, data []byte, chainID *big.Int) *types.Transaction {
		tx, err := key.SignTransaction(t.Context(), types.NewTx(&types.DynamicFeeTx{ChainID: chainID, To: &to, Data: data, Gas: 21000, GasFeeCap: big.NewInt(1), GasTipCap: big.NewInt(1)}), chainID)
		require.NoError(t, err)
		return tx
	}
	reward := append(append([]byte{}, rewardForTranscoder...), make([]byte, 96)...)
	require.NoError(t, policy(t.Context(), sign(bonding, reward, id)))
	require.ErrorContains(t, policy(t.Context(), sign(common.HexToAddress("0x9999"), reward, id)), "only broadcasts")
	require.ErrorContains(t, policy(t.Context(), sign(bonding, []byte{0x22, 0x8c, 0xb7, 0x33}, id)), "only broadcasts")
	require.ErrorContains(t, policy(t.Context(), sign(bonding, reward, big.NewInt(2))), "chain mismatch")
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newProtocol(t *testing.T, p Params, replacements uint64) *protocol {
	t.Helper()
	key, err := eth.OpenKeystoreFile(p.KeystoreFile, p.KeystorePasswordFile)
	require.NoError(t, err)
	rpc, err := eth.NewRPC(p.RPCURL, nil)
	require.NoError(t, err)
	t.Cleanup(rpc.Close)
	contracts, err := eth.NewContracts(rpc, *p.Controller)
	require.NoError(t, err)
	return &protocol{Contracts: contracts, key: key, chainID: big.NewInt(1), wait: eth.WaitOptions{Timeout: 200 * time.Millisecond, MaxReplacements: replacements}}
}

func TestRewardReusesNonceAfterRejectedBroadcast(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 0)
	f.Mu.Lock()
	f.RejectNext, f.MineAfter = true, 2
	f.Mu.Unlock()
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "broadcast", failureStage(err))
	_, err = caller.Reward(t.Context(), orchestrator)
	require.NoError(t, err)
	sent := f.Transactions()
	require.Len(t, sent, 2)
	require.Equal(t, sent[0].Nonce(), sent[1].Nonce(), "a rejected transaction must not leave a nonce gap")
}

func TestRewardKeepsTransactionWhenPendingNonceIsStale(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 0)
	f.Mu.Lock()
	f.LoseNextResponse = true
	f.Mu.Unlock()
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "broadcast", failureStage(err))
	f.Mu.Lock()
	f.StaleNonce = true
	f.Mu.Unlock()
	_, err = caller.Reward(t.Context(), common.HexToAddress("0x1004"))
	require.ErrorIs(t, err, errPending)
	require.Len(t, f.Transactions(), 1)
}

func TestRewardRejectsInconsistentNonceReads(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	f.FinalizedNonce = 1
	caller := newProtocol(t, serviceParams(t, f), 0)
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "confirm", failureStage(err))
	f.Mu.Lock()
	f.StaleNonce, f.StaleNonceValue = true, 0
	f.Mu.Unlock()
	_, err = caller.Reward(t.Context(), common.HexToAddress("0x1004"))
	require.ErrorIs(t, err, errPending)
	require.Len(t, f.Transactions(), 1)
}

func TestRewardReplacesDroppedTargetOnSameNonce(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 1)
	f.Mu.Lock()
	f.RejectNext, f.MineAfter = true, 2
	f.Mu.Unlock()
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "broadcast", failureStage(err))
	f.Mu.Lock()
	f.RewardCaller = common.HexToAddress("0x0200")
	f.Mu.Unlock()
	_, err = caller.Reward(t.Context(), common.HexToAddress("0x1004"))
	require.NoError(t, err)
	sent := f.Transactions()
	require.Len(t, sent, 2)
	require.Equal(t, sent[0].Nonce(), sent[1].Nonce())
}

func TestRewardRetargetPreservesReceiptOwnership(t *testing.T) {
	for _, tt := range []struct {
		name    string
		success bool
	}{
		{"succeeded", true},
		{"reverted", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := test.NewRedemptionRPC(t)
			caller := newProtocol(t, serviceParams(t, f), 1)
			f.Mu.Lock()
			f.LoseNextResponse = true
			f.Mu.Unlock()
			_, err := caller.Reward(t.Context(), orchestrator)
			require.Equal(t, "broadcast", failureStage(err))
			original := f.Transactions()[0]
			f.Mu.Lock()
			f.RewardCaller = common.HexToAddress("0x0200")
			f.OnMine = nil // Expose the receipt before the account nonce view advances.
			f.OnSend = func(_ *types.Transaction) { f.MineLocked(original, tt.success) }
			f.Mu.Unlock()
			hash, err := caller.Reward(t.Context(), common.HexToAddress("0x1004"))
			require.ErrorIs(t, err, errPending)
			require.Equal(t, original.Hash(), hash)
			require.Nil(t, caller.outstanding)
			require.Len(t, f.Transactions(), 2)
		})
	}
}

func TestRewardSpentAllowanceSkipsStalePendingRead(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 0)
	f.Mu.Lock()
	f.LoseNextResponse = true
	f.Mu.Unlock()
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "broadcast", failureStage(err))
	f.Mu.Lock()
	f.StaleNonce = true
	f.Mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err = caller.Reward(ctx, orchestrator)
	require.ErrorIs(t, err, errPending)
	require.NoError(t, ctx.Err())
}

func TestRewardRepricesDroppedTransaction(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 1)
	f.Mu.Lock()
	f.RejectNext, f.MineAfter = true, 2
	f.Mu.Unlock()
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "broadcast", failureStage(err))
	original := f.Transactions()[0]
	caller.BeforeBroadcast = func(_ context.Context, tx *types.Transaction) error {
		if tx.Hash() == original.Hash() {
			return errors.New("underpriced transaction")
		}
		return nil
	}
	_, err = caller.Reward(t.Context(), orchestrator)
	require.NoError(t, err)
	sent := f.Transactions()
	require.Len(t, sent, 2)
	require.Equal(t, original.Nonce(), sent[1].Nonce())
	require.Greater(t, sent[1].GasFeeCap().Cmp(original.GasFeeCap()), 0)
}

func TestRewardResumedWaitChecksEarlierAttempts(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 2)
	f.Mu.Lock()
	f.OnSend = func(_ *types.Transaction) {
		if len(f.Sent) == 2 {
			f.ReceiptError = true
		}
	}
	f.Mu.Unlock()
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "confirm", failureStage(err))
	sent := f.Transactions()
	require.Len(t, sent, 2)
	f.Mu.Lock()
	f.ReceiptError = false
	f.Mu.Unlock()
	f.Mine(sent[0], true)
	f.Mu.Lock()
	f.FinalizedNonce = 0 // Receipt is visible before the account nonce catches up.
	f.Mu.Unlock()
	hash, err := caller.Reward(t.Context(), orchestrator)
	require.NoError(t, err)
	require.Equal(t, sent[0].Hash(), hash)
	require.Nil(t, caller.outstanding)
}

func TestRewardPreservesReplacementAfterPolicyFailure(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 1)
	policy := broadcastPolicy(caller.Contracts, caller.chainID)
	checks := 0
	caller.BeforeBroadcast = func(ctx context.Context, tx *types.Transaction) error {
		checks++
		if checks == 2 {
			return errors.New("temporary policy lookup failure")
		}
		return policy(ctx, tx)
	}
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "confirm", failureStage(err))
	require.Len(t, f.Transactions(), 1)
	f.Mu.Lock()
	f.MineAfter = 2
	f.Mu.Unlock()
	_, err = caller.Reward(t.Context(), orchestrator)
	require.NoError(t, err)
	require.Len(t, f.Transactions(), 2)
}

func TestRewardSignerOutageKeepsNonce(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 1)
	service := test.NewExternalSigner(t)
	signer, err := eth.OpenExternalSigner(t.Context(), service.URL, service.Address, time.Second)
	require.NoError(t, err)
	caller.key = signer
	service.SetDown(true)
	_, err = caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "sign", failureStage(err))
	require.Empty(t, f.Transactions())
	service.SetDown(false)
	f.Mu.Lock()
	f.OnSend = func(*types.Transaction) { service.SetDown(true) }
	f.Mu.Unlock()
	_, err = caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "confirm", failureStage(err), "the fee replacement cannot be signed")
	require.Len(t, f.Transactions(), 1)
	service.SetDown(false)
	f.Mu.Lock()
	f.MineAfter = 2
	f.Mu.Unlock()
	_, err = caller.Reward(t.Context(), orchestrator)
	require.NoError(t, err)
	sent := f.Transactions()
	require.Len(t, sent, 2)
	require.Zero(t, sent[0].Nonce())
	require.Equal(t, sent[0].Nonce(), sent[1].Nonce())
}

func TestServeWithExternalSigner(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	p := serviceParams(t, f)
	p.KeystorePasswordFile = ""
	require.ErrorContains(t, p.Validate(), "or an external signer")
	service := test.NewExternalSigner(t)
	p.ExternalSigner.Value, p.ExternalSignerTimeout, p.Account = service.URL, time.Second, &service.Address
	require.ErrorContains(t, p.Validate(), "cannot be combined with keystore settings")
	p.KeystoreFile = ""
	f.Mu.Lock()
	f.MineAfter = 1
	f.Mu.Unlock()
	logs := start(t, p)
	require.Eventually(t, func() bool { return len(f.Transactions()) == 1 }, 5*time.Second, 20*time.Millisecond, "logs: %s", logs)
	require.Equal(t, 1, service.Calls("eth_signTransaction"))
}

func TestRewardInitialPolicyFailureLeavesNonceFree(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 0)
	caller.BeforeBroadcast = func(context.Context, *types.Transaction) error {
		return errors.New("policy lookup unavailable")
	}
	_, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "broadcast", failureStage(err))
	require.Nil(t, caller.outstanding)
	require.Empty(t, f.Transactions())
	caller.BeforeBroadcast = nil
	f.Mu.Lock()
	f.MineAfter = 1
	f.Mu.Unlock()
	_, err = caller.Reward(t.Context(), common.HexToAddress("0x1004"))
	require.NoError(t, err)
	require.Len(t, f.Transactions(), 1)
}

func TestRewardReportsRevertedReplacementHash(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	caller := newProtocol(t, serviceParams(t, f), 1)
	f.Mu.Lock()
	f.MineAfter = 2
	f.OnMine = func(tx *types.Transaction) { f.Receipts[tx.Hash()].Status = types.ReceiptStatusFailed }
	f.Mu.Unlock()
	hash, err := caller.Reward(t.Context(), orchestrator)
	require.Equal(t, "confirm", failureStage(err))
	require.ErrorContains(t, err, "reverted")
	sent := f.Transactions()
	require.Len(t, sent, 2)
	require.Equal(t, sent[1].Hash(), hash)
	require.Nil(t, caller.outstanding)
}

func TestRewardKeepsUnresolvedTransactionOnOneNonce(t *testing.T) {
	for _, tc := range []struct {
		name         string
		lostResponse bool
		replacements uint64
		stage        string
	}{
		{"confirmation timeout", false, 1, "confirm"},
		{"accepted send with lost response", true, 0, "broadcast"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := test.NewRedemptionRPC(t)
			p := serviceParams(t, f)
			caller := newProtocol(t, p, tc.replacements)
			f.Mu.Lock()
			f.LoseNextResponse = tc.lostResponse
			f.Mu.Unlock()
			_, err := caller.Reward(t.Context(), orchestrator)
			require.Equal(t, tc.stage, failureStage(err))
			nonces := func() map[uint64]bool {
				seen := map[uint64]bool{}
				for _, tx := range f.Transactions() {
					seen[tx.Nonce()] = true
				}
				return seen
			}
			require.Len(t, nonces(), 1)

			// A restarted service finds the transaction by nonce and sends nothing.
			_, err = newProtocol(t, p, 0).Reward(t.Context(), orchestrator)
			require.ErrorIs(t, err, errPending)
			require.Len(t, nonces(), 1)

			// The replacement allowance is for the transaction's whole life, not per poll.
			spent := len(f.Transactions())
			_, err = caller.Reward(t.Context(), orchestrator)
			require.ErrorIs(t, err, errPending)
			require.Len(t, f.Transactions(), spent)
			require.Len(t, nonces(), 1)

			// Once it lands, nothing more is sent; the next status read decides.
			sent := f.Transactions()
			f.Mine(sent[len(sent)-1], true)
			_, err = caller.Reward(t.Context(), orchestrator)
			require.ErrorIs(t, err, errPending)
			require.Len(t, f.Transactions(), len(sent))
		})
	}
}

func TestRewardStopsReplacingWhenNotPayable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*test.RedemptionRPC)
	}{
		{"revoked", func(f *test.RedemptionRPC) { f.RewardCaller = common.HexToAddress("0x0200") }},
		{"round uninitialized", func(f *test.RedemptionRPC) { f.RoundUninitialized = true }},
		{"orchestrator inactive", func(f *test.RedemptionRPC) { f.Inactive = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := test.NewRedemptionRPC(t)
			caller := newProtocol(t, serviceParams(t, f), 1)
			f.Mu.Lock()
			f.OnSend = func(*types.Transaction) { tc.change(f) } // Happens while the transaction is pending.
			f.Mu.Unlock()
			_, err := caller.Reward(t.Context(), orchestrator)
			require.ErrorIs(t, err, errNotNeeded)
			require.Len(t, f.Transactions(), 1, "a reward that would revert is not replaced")
		})
	}
}
