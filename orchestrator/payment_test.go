package orchestrator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/livepeer/node/destination"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/test"
	"github.com/livepeer/node/pm"
	"github.com/livepeer/node/pm/wire"
	"github.com/livepeer/node/signer"
	"github.com/stretchr/testify/require"
)

type paymentTestChain struct{}

func (paymentTestChain) Snapshot(context.Context) (pm.ChainSnapshot, error) {
	return pm.ChainSnapshot{Block: big.NewInt(50), Round: big.NewInt(5), CurrentRound: big.NewInt(5), CurrentRoundStartBlock: new(big.Int), RoundLength: big.NewInt(1000), TicketValidityPeriod: big.NewInt(3), RoundHash: ethcommon.HexToHash("0x1234")}, nil
}
func (c paymentTestChain) PayerFunds(ctx context.Context, _, _ ethcommon.Address) (pm.PayerFunds, error) {
	snapshot, err := c.Snapshot(ctx)
	return pm.PayerFunds{Snapshot: snapshot, Deposit: big.NewInt(1000000000), Reserve: big.NewInt(1000000000), WithdrawRound: new(big.Int)}, err
}
func (paymentTestChain) IsActiveAt(context.Context, ethcommon.Address, pm.ChainSnapshot) (bool, error) {
	return true, nil
}

func paymentTestKey(t *testing.T) *eth.Key {
	t.Helper()
	path, passwordPath := test.WriteKeystore(t, nil)
	key, err := eth.OpenKeystoreFile(path, passwordPath)
	require.NoError(t, err)
	return key
}

// Adapted from go-livepeer/server/ai_http_test.go's paid reservation,
// fixed-price accounting, and follow-up payment rejection cases.
func TestPaidFixedSessionWithRemoteSigner(t *testing.T) {
	recipient := paymentTestKey(t)
	payer := paymentTestKey(t)
	store, err := OpenRedeemerDB(filepath.Join(t.TempDir(), "recipient.sqlite"))
	require.NoError(t, err)
	defer store.Close()
	max := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	engine, err := NewPaymentEngine(store, paymentTestChain{}, recipient.Address(), big.NewInt(11), new(big.Int).Sub(max, big.NewInt(1)))
	require.NoError(t, err)
	registry := NewRegistry("bootstrap", "http://example.com", time.Second, 30*time.Second)
	registry.idleTimeout = 30 * time.Second
	registry.SetWeiPerUSD(big.NewRat(10, 1))
	registration := heartbeatRequest{RunnerID: "runner1", RunnerURL: "http://127.0.0.1:9000", App: "demo", Mode: "persistent", Capacity: 1, PriceInfo: priceInfo{Price: "1", Currency: "usd", Unit: "fixed"}}
	resp, status, err := registry.Heartbeat(registration, "bootstrap")
	require.NoError(t, err)
	registration.RunnerID = resp.RunnerID
	_, _, err = registry.Heartbeat(registration, resp.HeartbeatSecret)
	require.NoError(t, err)
	require.Equal(t, 200, status)
	require.Equal(t, "runner1", resp.RunnerID)
	policy, err := destination.New("runner", []string{"127.0.0.1:9000"})
	require.NoError(t, err)
	server := NewServer(registry, policy, policy, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer server.Close()
	server.SetPayment(engine)
	inventory := registry.Discovery()
	require.Len(t, inventory, 1)
	require.Equal(t, recipient.Address().Hex(), inventory[0].Orchestrator)
	signerService, err := signer.NewService(payer)
	require.NoError(t, err)
	defer signerService.Close()
	signerService.SetPaymentChain(paymentTestChain{})
	reserveURL := "/apps/runner1/session"
	first := httptest.NewRequest(http.MethodPost, reserveURL, nil)
	first.Header.Set("Livepeer-Payer-Address", payer.Address().Hex())
	w := httptest.NewRecorder()
	server.ServeHTTP(w, first)
	require.Equal(t, 402, w.Code, w.Body.String())
	var challenge Challenge
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &challenge))
	require.NotEmpty(t, challenge.PaymentParams)
	signerBody, err := json.Marshal(map[string]any{"orchestrator": challenge.PaymentParams, "type": "fixed", "ManifestID": challenge.ManifestID})
	require.NoError(t, err)
	signReq := httptest.NewRequest(http.MethodPost, "/generate-live-payment", bytes.NewReader(signerBody))
	signed := httptest.NewRecorder()
	signerService.ServeHTTP(signed, signReq)
	require.Equal(t, 200, signed.Code, signed.Body.String())
	var payment struct {
		Payment  string `json:"payment"`
		SegCreds string `json:"segCreds"`
	}
	require.NoError(t, json.Unmarshal(signed.Body.Bytes(), &payment))
	// A quote already issued to the payer remains valid when a heartbeat
	// changes the advertised price before the reservation is paid.
	_, _, err = registry.Heartbeat(heartbeatRequest{RunnerID: "runner1", RunnerURL: "http://127.0.0.1:9000", App: "demo", Mode: "persistent", Capacity: 1, PriceInfo: priceInfo{Price: "2", Currency: "usd", Unit: "fixed"}}, resp.HeartbeatSecret)
	require.NoError(t, err)
	paid := httptest.NewRequest(http.MethodPost, reserveURL, nil)
	paid.Header.Set("Livepeer-Payment", payment.Payment)
	paid.Header.Set("Livepeer-Segment", payment.SegCreds)
	occupied, _, _, _, err := registry.Reserve("runner1")
	require.NoError(t, err)
	w = httptest.NewRecorder()
	server.ServeHTTP(w, paid.Clone(t.Context()))
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	count, err := store.WinningTicketCount(payer.Address())
	require.NoError(t, err)
	require.Zero(t, count, "capacity rejection must not accept the ticket")
	registry.ReleaseBySession(occupied)
	w = httptest.NewRecorder()
	server.ServeHTTP(w, paid)
	require.Equal(t, 200, w.Code, w.Body.String())
	var reservation map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reservation))
	require.Equal(t, challenge.ManifestID, reservation["session_id"])
	pinned, _, err := registry.PriceForSession("runner1", challenge.ManifestID)
	require.NoError(t, err)
	require.Equal(t, "10", pinned.Price.String())
	balance, err := engine.Balance(challenge.ManifestID)
	require.NoError(t, err)
	require.True(t, balance.Sign() >= 0 && balance.Cmp(big.NewRat(1, 1)) < 0)
	count, err = store.WinningTicketCount(payer.Address())
	require.NoError(t, err)
	require.Equal(t, 1, count)
	w = httptest.NewRecorder()
	followup := httptest.NewRequest(http.MethodPost, challenge.PaymentURL, nil)
	server.ServeHTTP(w, followup)
	require.Equal(t, 409, w.Code)
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "payment_tickets_total", map[string]string{"kind": "accepted"}))
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "payment_fixed_charges_total", map[string]string{"app": "demo"}))
	registry.mu.Lock()
	session := registry.apps["runner1"].Sessions[challenge.ManifestID]
	deadline := session.idleDeadline
	registry.mu.Unlock()
	require.False(t, deadline.IsZero())
	for range 3 {
		server.ChargePaidSessions(t.Context())
	}
	registry.mu.Lock()
	afterBilling := session.idleDeadline
	registry.mu.Unlock()
	require.Equal(t, deadline, afterBilling)
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "payment_operations_total", map[string]string{"operation": "charge"}), "scheduler ticks must not count another fixed-price debit")
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "payment_operations_total", map[string]string{"operation": "receive", "outcome": "success"}))
}

func TestPinnedPythonPaidSingleShot(t *testing.T) {
	if testing.Short() {
		t.Skip("Python SDK integration test")
	}
	python, export, root := pinnedPythonSDK(t)

	runner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Livepeer-Session-Token") == "" {
			http.Error(w, "missing session", http.StatusForbidden)
			return
		}
		var request map[string]string
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid JSON", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"paid": true, "prompt": request["prompt"]})
	}))
	defer runner.Close()
	payer := paymentTestKey(t)
	recipient := paymentTestKey(t)
	store, err := OpenRedeemerDB(filepath.Join(t.TempDir(), "recipient.sqlite"))
	require.NoError(t, err)
	defer store.Close()
	max := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	engine, err := NewPaymentEngine(store, paymentTestChain{}, recipient.Address(), big.NewInt(11), new(big.Int).Sub(max, big.NewInt(1)))
	require.NoError(t, err)
	registry := NewRegistry("", "http://127.0.0.1:0", time.Second, 30*time.Second)
	registry.SetWeiPerUSD(big.NewRat(10, 1))
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "paid-python", RunnerURL: runner.URL, App: "paid-python-app", Mode: "single-shot", Status: "ready", Capacity: 1, PriceInfo: priceInfo{Price: "1", Currency: "usd", Unit: "fixed"}}))
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "paid-python-live", RunnerURL: runner.URL, App: "paid-python-app", Mode: "single-shot", Status: "ready", Capacity: 1, PriceInfo: priceInfo{Price: "3600", Currency: "usd", Unit: "hour"}}))
	policy, err := destination.New("runner", []string{strings.TrimPrefix(runner.URL, "http://")})
	require.NoError(t, err)
	server := NewServer(registry, policy, policy, slog.New(slog.NewTextHandler(io.Discard, nil)))
	server.SetPayment(engine)
	orch := httptest.NewUnstartedServer(server)
	defer orch.Close()
	registry.service = "http://" + orch.Listener.Addr().String()
	server.apiOrigin = mustURL(t, registry.service)
	orch.Start()
	signerService, err := signer.NewService(payer)
	require.NoError(t, err)
	defer signerService.Close()
	signerService.SetPaymentChain(paymentTestChain{})
	signerHTTP := httptest.NewServer(signerService)
	defer signerHTTP.Close()
	fixture := filepath.Join(root, "cmd", "livepeer", "testdata", "python_paid_compat.py")
	command := exec.Command(python, fixture, orch.URL, signerHTTP.URL)
	command.Env = append(os.Environ(), "PYTHONPATH="+filepath.Join(export, "src"))
	output, err := command.CombinedOutput()
	require.NoError(t, err, string(output))
	require.Contains(t, string(output), "Pinned Python runner paid fixed and live calls passed")
	count, err := store.WinningTicketCount(payer.Address())
	require.NoError(t, err)
	require.Equal(t, 11, count)
}

func TestPinnedPythonSignerDiscovery(t *testing.T) {
	if testing.Short() {
		t.Skip("Python SDK integration test")
	}
	python, export, root := pinnedPythonSDK(t)
	registry := NewRegistry("", "http://127.0.0.1:0", time.Second, 30*time.Second)
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "discovery-runner", RunnerURL: "https://runner.example", App: "discovery-app", Mode: "single-shot", Status: "ready", Capacity: 1, GPU: &runnerGPU{ID: "0", Name: "H100", VRAMMB: 80000}}))
	policy, err := destination.New("runner", nil)
	require.NoError(t, err)
	server := NewServer(registry, policy, policy, slog.New(slog.NewTextHandler(io.Discard, nil)))
	orch := httptest.NewUnstartedServer(server)
	defer orch.Close()
	registry.service = "http://" + orch.Listener.Addr().String()
	server.apiOrigin = mustURL(t, registry.service)
	orch.Start()
	signerService, err := signer.NewService(paymentTestKey(t))
	require.NoError(t, err)
	defer signerService.Close()
	signerService.SetPaymentChain(paymentTestChain{})
	endpoint := mustURL(t, orch.URL)
	require.NoError(t, signerService.SetDiscovery([]*url.URL{endpoint}, endpoint.Host))
	signerHTTP := httptest.NewServer(signerService)
	defer signerHTTP.Close()
	fixture := filepath.Join(root, "cmd", "livepeer", "testdata", "python_signer_discovery.py")
	command := exec.Command(python, fixture, signerHTTP.URL)
	command.Env = append(os.Environ(), "PYTHONPATH="+filepath.Join(export, "src"))
	output, err := command.CombinedOutput()
	require.NoError(t, err, string(output))
	require.Contains(t, string(output), "Pinned Python signer discovery passed")
}

func pinnedPythonSDK(t *testing.T) (python, export, root string) {
	t.Helper()
	_, testFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root = filepath.Clean(filepath.Join(filepath.Dir(testFile), ".."))
	python, export = test.PythonSDK(t, root)
	if python == "" {
		t.Skip("pinned Python runner interpreter unavailable")
	}
	return
}

type advancingPaymentChain struct{ block atomic.Int64 }

func (c *advancingPaymentChain) Snapshot(context.Context) (pm.ChainSnapshot, error) {
	return pm.ChainSnapshot{Block: big.NewInt(c.block.Load()), Round: big.NewInt(5), CurrentRound: big.NewInt(5), CurrentRoundStartBlock: new(big.Int), RoundLength: big.NewInt(1000), TicketValidityPeriod: big.NewInt(3), RoundHash: ethcommon.HexToHash("0x1234")}, nil
}
func (c *advancingPaymentChain) PayerFunds(ctx context.Context, _, _ ethcommon.Address) (pm.PayerFunds, error) {
	snapshot, err := c.Snapshot(ctx)
	return pm.PayerFunds{Snapshot: snapshot, Deposit: big.NewInt(1000000000), Reserve: big.NewInt(1000000000), WithdrawRound: new(big.Int)}, err
}
func (c *advancingPaymentChain) IsActiveAt(context.Context, ethcommon.Address, pm.ChainSnapshot) (bool, error) {
	return true, nil
}

func TestRefreshPaymentReportsUnavailableRedemptionWindow(t *testing.T) {
	e, chain, key, _ := newRecipientTestEngine(t)
	_, server := reviewServer(t, "http://127.0.0.1:1")
	t.Cleanup(server.Close)
	server.SetPayment(e)
	info := issueRecipientParams(t, e, key)
	payer := crypto.PubkeyToAddress(key.PublicKey)
	body, err := json.Marshal(map[string]string{"sender": payer.Hex(), "manifest_id": info.Auth.SessionID})
	require.NoError(t, err)
	refreshUnavailable := func() {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/refresh-payment", bytes.NewReader(body)))
		require.Equal(t, http.StatusBadGateway, w.Code)
		require.Contains(t, w.Body.String(), "payment challenge unavailable")
	}
	chain.snapshotErr = eth.ErrObservationUnavailable
	refreshUnavailable()
	chain.snapshotErr = nil
	chain.block, chain.roundLength, chain.validity = 90, 130, 1
	refreshUnavailable()
	chain.block--
	require.ErrorIs(t, receiveRecipientPayment(t, e, key, info, 1), ErrInvalidPayment, "the refused refresh still observed expiry")
	requireNoRecipientCredit(t, e, payer)
}

func TestPinnedPythonSustainedPaymentRefresh(t *testing.T) {
	if testing.Short() {
		t.Skip("Python SDK integration")
	}
	python, export, root := pinnedPythonSDK(t)
	chain := new(advancingPaymentChain)
	chain.block.Store(50)
	payer, recipient := paymentTestKey(t), paymentTestKey(t)
	store, err := OpenRedeemerDB(filepath.Join(t.TempDir(), "payments.sqlite"))
	require.NoError(t, err)
	defer store.Close()
	max := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	engine, err := NewPaymentEngine(store, chain, recipient.Address(), big.NewInt(20), new(big.Int).Add(new(big.Int).Quo(max, big.NewInt(2)), big.NewInt(1)))
	require.NoError(t, err)
	registry := NewRegistry("", "http://127.0.0.1:0", time.Second, time.Minute)
	registry.SetWeiPerUSD(big.NewRat(360000, 1))
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "live", RunnerURL: "https://runner.example", App: "refresh-test", Mode: "persistent", PriceInfo: priceInfo{Price: "1", Currency: "usd", Unit: "hour"}}))
	policy, err := destination.New("runner", nil)
	require.NoError(t, err)
	app := NewServer(registry, policy, policy, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer app.Close()
	app.SetPayment(engine)
	var refreshes atomic.Int32
	orch := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/test/expire-auth" {
			// The SDK treats payment parameters as opaque bytes.
			data, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			info, err := wire.DecodeOrchestratorInfo(data)
			require.NoError(t, err)
			info.Auth.Expiration = time.Now().Add(-time.Minute).Unix()
			_, _ = w.Write(wire.EncodeOrchestratorInfo(info))
			return
		}
		if r.URL.Path == "/test/advance" {
			chain.block.Add(40)
			w.WriteHeader(200)
			return
		}
		if r.URL.Path == "/refresh-payment" {
			refreshes.Add(1)
		}
		app.ServeHTTP(w, r)
	}))
	registry.service = "http://" + orch.Listener.Addr().String()
	app.apiOrigin = mustURL(t, registry.service)
	orch.Start()
	defer orch.Close()
	service, err := signer.NewService(payer)
	require.NoError(t, err)
	defer service.Close()
	service.SetPaymentChain(chain)
	signed := httptest.NewServer(service)
	defer signed.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, filepath.Join(root, "cmd", "livepeer", "testdata", "python_payment_refresh.py"), orch.URL, signed.URL)
	cmd.Env = append(os.Environ(), "PYTHONPATH="+filepath.Join(export, "src"), "PYTHONDONTWRITEBYTECODE=1")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
	require.Contains(t, string(output), "signed state preserved")
	require.Equal(t, int32(3), refreshes.Load())
	_, sessions := registry.Counts()
	require.Zero(t, sessions)
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err)
	return u
}

func TestMultiAppPaidIsolationAndDrain(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Header.Get("Livepeer-Runner-Route"))
	}))
	defer upstream.Close()
	engine, chain, payerKey, _ := newRecipientTestEngine(t)
	registry, server := reviewServer(t, upstream.URL)
	defer server.Close()
	registry.SetWeiPerUSD(big.NewRat(10, 1))
	server.SetPayment(engine)
	a, b := registeredApp("live"), registeredApp("fixed")
	a.RunnerURL, b.RunnerURL = upstream.URL, upstream.URL
	a.PriceInfo = priceInfo{Price: "3600", Currency: "usd", Unit: "hour"}
	b.Mode, b.PriceInfo = "single-shot", priceInfo{Price: "2", Currency: "usd", Unit: "fixed"}
	a.Capacity, b.Capacity = 1, 1
	busy := a
	busy.ID, busy.Capacity = "busy", 10000
	owner := appHeartbeat(t, registry, "owner", "bootstrap", a, b, busy)
	for _, path := range []string{"/apps/live/session", "/apps/fixed/app"} {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, nil))
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	}
	require.Empty(t, registry.sessions)
	appHeartbeat(t, registry, owner.RunnerID, owner.HeartbeatSecret, a, b, busy)
	payer := crypto.PubkeyToAddress(payerKey.PublicKey)
	request := func(method, path, payment, segment string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, nil)
		r.Header.Set("Livepeer-Payer-Address", payer.Hex())
		r.Header.Set("Livepeer-Payment", payment)
		r.Header.Set("Livepeer-Segment", segment)
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		return w
	}
	challenge := func(method, path string) Challenge {
		var challenge Challenge
		for _, busy := range []string{strings.Split(path, "/")[2], "busy"} {
			count, capacityErr := registry.apps[busy].Capacity, errRunnerCapacity
			if busy == "busy" {
				capacityErr = errSessionCapacity
			}
			for i := range count {
				_, _, _, _, err := registry.ReserveWithID(busy, fmt.Sprintf("held-%d", i))
				require.NoError(t, err)
			}
			sessions := len(engine.sessions)
			operations := test.MetricSum(t, registry.metrics.Registry, "payment_operations_total", nil)
			for _, address := range []string{payer.Hex(), ""} {
				r := httptest.NewRequest(method, path, nil)
				r.Header.Set("Livepeer-Payer-Address", address)
				w := httptest.NewRecorder()
				server.ServeHTTP(w, r)
				require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
				require.JSONEq(t, fmt.Sprintf(`{"error":%q}`, capacityErr.Error()), w.Body.String())
			}
			require.Len(t, engine.sessions, sessions)
			require.Len(t, registry.sessions, count)
			require.Equal(t, operations, test.MetricSum(t, registry.metrics.Registry, "payment_operations_total", nil))
			require.Zero(t, test.MetricSum(t, registry.metrics.Registry, "upstream_requests_total", nil))
			registry.ReleaseBySession("held-0")
			w := request(method, path, "", "")
			require.Equal(t, http.StatusPaymentRequired, w.Code, w.Body.String())
			challenge = Challenge{}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &challenge))
			require.NotEmpty(t, challenge.PaymentParams)
			require.Contains(t, engine.sessions, challenge.ManifestID)
			require.Len(t, registry.sessions, count-1, "challenges must not reserve capacity")
			for i := 1; i < count; i++ {
				registry.ReleaseBySession(fmt.Sprintf("held-%d", i))
			}
		}
		return challenge
	}
	signed := func(challenge Challenge, nonces ...uint32) (string, string) {
		info, err := engine.ChallengeInfo(challenge.ManifestID)
		require.NoError(t, err)
		payment, segment := recipientPayment(t, payerKey, info, nonces...)
		return base64.StdEncoding.EncodeToString(wire.EncodePayment(payment)), base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment))
	}
	live := challenge(http.MethodPost, "/apps/live/session")
	fixed := challenge(http.MethodGet, "/apps/fixed/app")
	require.Contains(t, live.PaymentURL, "/apps/live/session/")
	require.Contains(t, fixed.PaymentURL, "/apps/fixed/session/")
	livePrice, _, err := engine.ChallengePrice("live", live.ManifestID)
	require.NoError(t, err)
	require.EqualValues(t, 10, livePrice)
	fixedPrice, _, err := engine.ChallengePrice("fixed", fixed.ManifestID)
	require.NoError(t, err)
	require.EqualValues(t, 20, fixedPrice)
	lp, ls := signed(live, 1, 2, 3)
	w := request(http.MethodGet, "/apps/fixed/app", lp, ls)
	require.Equal(t, 403, w.Code, w.Body.String())
	a.Status = "draining"
	appHeartbeat(t, registry, "owner", owner.HeartbeatSecret, a, b)
	w = request(http.MethodPost, "/apps/live/session", lp, ls)
	require.Equal(t, 404, w.Code, w.Body.String())
	count, err := engine.store.WinningTicketCount(payer)
	require.NoError(t, err)
	require.Zero(t, count, "rejected work cannot consume tickets")
	a.Status = "ready"
	appHeartbeat(t, registry, "owner", owner.HeartbeatSecret, a, b)
	// Withdraw after the paid reservation is created but before receipt completes.
	chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
		appHeartbeat(t, registry, "owner", owner.HeartbeatSecret, b)
		return funds, nil
	}
	w = request(http.MethodPost, "/apps/live/session", lp, ls)
	require.Equal(t, 200, w.Code, w.Body.String())
	chain.funds = nil
	require.True(t, registry.apps["live"].Removing)
	ctx, ok := registry.sessionContext("live", live.ManifestID)
	require.True(t, ok)
	before, err := engine.Balance(live.ManifestID)
	require.NoError(t, err)
	require.NoError(t, engine.Charge(t.Context(), live.ManifestID, time.Now().Add(time.Second)))
	after, err := engine.Balance(live.ManifestID)
	require.NoError(t, err)
	require.Positive(t, before.Cmp(after))
	fp, fs := signed(fixed, 1, 2, 3)
	w = request(http.MethodGet, "/apps/fixed/app", fp, fs)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Equal(t, "fixed", w.Body.String())
	require.NoError(t, ctx.Err())
	require.Equal(t, "live", registry.sessions[live.ManifestID].ID)
	require.NotContains(t, registry.sessions, fixed.ManifestID)
	// Follow-up payment and refresh remain available for the draining live app.
	refreshBody := mustJSON(t, map[string]string{"sender": payer.Hex(), "manifest_id": live.ManifestID})
	w = httptest.NewRecorder()
	server.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/refresh-payment", bytes.NewReader(refreshBody)))
	require.Equal(t, 200, w.Code, w.Body.String())
	next, segment := signed(live, 4, 5, 6)
	w = request(http.MethodPost, live.PaymentURL, next, segment)
	require.Equal(t, 200, w.Code, w.Body.String())
	w = request(http.MethodPost, fixed.PaymentURL, next, segment)
	require.Equal(t, 404, w.Code, w.Body.String())
	require.NoError(t, ctx.Err())
	require.Positive(t, test.MetricSum(t, registry.metrics.Registry, "payment_charge_eth_total", map[string]string{"runner_id": "owner", "app_id": "live"}))
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "payment_fixed_charges_total", map[string]string{"runner_id": "owner", "app_id": "fixed"}))
	registry.apps["live"].drainDeadline = time.Now()
	registry.Expire()
	require.ErrorIs(t, context.Cause(ctx), errRunnerUnavailable)
	require.NotContains(t, registry.apps, "live")
	require.Contains(t, registry.apps, "fixed")
	before, err = engine.Balance(live.ManifestID)
	require.NoError(t, err)
	server.ChargePaidSessions(t.Context())
	after, err = engine.Balance(live.ManifestID)
	require.NoError(t, err)
	require.Zero(t, before.Cmp(after), "expired sessions stop billing")
	w = request(http.MethodPost, live.PaymentURL, next, segment)
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
}

func TestAppIDReuseRejectsPreviousRegistrationQuotes(t *testing.T) {
	for _, sameOwner := range []bool{false, true} {
		t.Run(fmt.Sprintf("same-owner=%t", sameOwner), func(t *testing.T) {
			engine, _, key, _ := newRecipientTestEngine(t)
			registry, server := reviewServer(t, "http://127.0.0.1:1")
			defer server.Close()
			registry.SetWeiPerUSD(big.NewRat(1, 1))
			server.SetPayment(engine)
			a := registeredApp("reused")
			a.PriceInfo = priceInfo{Price: "3600", Currency: "usd", Unit: "hour"}
			owner := appHeartbeat(t, registry, "old-owner", "bootstrap", a)
			appHeartbeat(t, registry, owner.RunnerID, owner.HeartbeatSecret, a)
			request := func(payment, segment string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodPost, "/apps/reused/session", nil)
				req.Header.Set("Livepeer-Payer-Address", crypto.PubkeyToAddress(key.PublicKey).Hex())
				req.Header.Set("Livepeer-Payment", payment)
				req.Header.Set("Livepeer-Segment", segment)
				w := httptest.NewRecorder()
				server.ServeHTTP(w, req)
				return w
			}
			w := request("", "")
			require.Equal(t, 402, w.Code, w.Body.String())
			var old Challenge
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &old))
			info, err := engine.ChallengeInfo(old.ManifestID)
			require.NoError(t, err)
			payment, segment := recipientPayment(t, key, info, 1, 2, 3)
			encodedPayment := base64.StdEncoding.EncodeToString(wire.EncodePayment(payment))
			encodedSegment := base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment))
			pending := httptest.NewRequest(http.MethodPost, "/apps/reused/session", nil)
			pending.Header.Set("Livepeer-Payment", encodedPayment)
			pending.Header.Set("Livepeer-Segment", encodedSegment)
			quote, _, err := server.reservationPrice(pending, "reused")
			require.NoError(t, err)
			appHeartbeat(t, registry, "old-owner", owner.HeartbeatSecret)
			a.App, a.PriceInfo.Price = "replacement", "360000"
			if sameOwner {
				appHeartbeat(t, registry, "old-owner", owner.HeartbeatSecret, a)
			} else {
				fresh := appHeartbeat(t, registry, "new-owner", "bootstrap", a)
				appHeartbeat(t, registry, "new-owner", fresh.HeartbeatSecret, a)
			}
			// A quote already fetched by a request must be checked again under the admission lock.
			_, _, _, status, err := registry.reserveWithPrice("reused", old.ManifestID, &quote, "persistent")
			require.Error(t, err)
			require.Equal(t, 409, status)
			w = request(encodedPayment, encodedSegment)
			require.Equal(t, 409, w.Code, w.Body.String())
			require.Empty(t, registry.sessions)
			count, err := engine.store.WinningTicketCount(crypto.PubkeyToAddress(key.PublicKey))
			require.NoError(t, err)
			require.Zero(t, count)
			// A fresh challenge binds the replacement registration and its current quote.
			w = request("", "")
			require.Equal(t, 402, w.Code, w.Body.String())
			var fresh Challenge
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &fresh))
			info, err = engine.ChallengeInfo(fresh.ManifestID)
			require.NoError(t, err)
			payment, segment = recipientPayment(t, key, info, 1, 2, 3)
			w = request(base64.StdEncoding.EncodeToString(wire.EncodePayment(payment)), base64.StdEncoding.EncodeToString(wire.EncodeSegData(segment)))
			require.Equal(t, 200, w.Code, w.Body.String())
			actual, _, err := registry.PriceForSession("reused", fresh.ManifestID)
			require.NoError(t, err)
			require.Equal(t, "100", actual.Price.String())
		})
	}
}

func TestAdaptiveHTTPRejectionsAndRefresh(t *testing.T) {
	legacy, chain, _, _ := newRecipientTestEngine(t)
	payer := paymentTestKey(t)
	engine, err := NewAdaptivePaymentEngine(legacy.store, chain, legacy.recipient, big.NewInt(760), TicketSizing{
		PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 5,
	})
	require.NoError(t, err)
	registry, server := reviewServer(t, "http://127.0.0.1:1")
	t.Cleanup(server.Close)
	registry.SetWeiPerUSD(big.NewRat(1, 1))
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "runner", App: "demo", Mode: "persistent",
		RunnerURL: "http://127.0.0.1:1", Capacity: 1, PriceInfo: priceInfo{Price: "57600", Currency: "usd", Unit: "hour"}}))
	server.SetPayment(engine)
	sign, err := signer.NewService(payer)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sign.Close()) })
	sign.SetPaymentChain(chain)
	reserve := int64(1_000_000)
	chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
		funds.Reserve.SetInt64(reserve)
		return funds, nil
	}

	const openingURL = "/apps/runner/session"
	post := func(handler http.Handler, path string, status int, body any, headers map[string]string, result any) {
		t.Helper()
		var input io.Reader
		if body != nil {
			input = bytes.NewReader(mustJSON(t, body))
		}
		req := httptest.NewRequest(http.MethodPost, path, input)
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		require.Equal(t, status, w.Code, w.Body.String())
		if result != nil {
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), result))
		}
	}
	type signedPayment struct {
		Payment  string          `json:"payment"`
		SegCreds string          `json:"segCreds"`
		State    json.RawMessage `json:"state"`
	}
	signQuote := func(challenge Challenge, state json.RawMessage) signedPayment {
		var signed signedPayment
		post(sign, "/generate-live-payment", http.StatusOK, map[string]any{
			"orchestrator": challenge.PaymentParams, "type": "live", "ManifestID": challenge.ManifestID, "state": state,
		}, nil, &signed)
		require.NotEmpty(t, signed.State)
		return signed
	}
	submit := func(path string, payment signedPayment, status int) {
		post(server, path, status, nil, map[string]string{"Livepeer-Payment": payment.Payment, "Livepeer-Segment": payment.SegCreds}, nil)
	}
	var challenge Challenge
	post(server, openingURL, http.StatusPaymentRequired, nil, map[string]string{"Livepeer-Payer-Address": payer.Address().Hex()}, &challenge)
	refresh := func() Challenge {
		var fresh Challenge
		post(server, "/refresh-payment", http.StatusOK,
			map[string]string{"sender": payer.Address().Hex(), "manifest_id": challenge.ManifestID}, nil, &fresh)
		return fresh
	}

	opening := signQuote(challenge, nil)
	reserve = 0
	submit(openingURL, opening, http.StatusBadRequest)
	_, _, err = registry.PriceForSession("runner", challenge.ManifestID)
	require.Error(t, err, "a rejected opening releases the reservation")

	reserve = 1_000_000
	submit(openingURL, opening, http.StatusOK)
	topup := signQuote(refresh(), opening.State)
	encoded, err := base64.StdEncoding.DecodeString(topup.Payment)
	require.NoError(t, err)
	tickets, err := wire.DecodePayment(encoded)
	require.NoError(t, err)
	require.Len(t, tickets.PayerParams, 1, "a top-up bills elapsed time at the metered cadence")
	reserve = 0
	submit(challenge.PaymentURL, topup, http.StatusBadRequest)
	_, _, err = registry.PriceForSession("runner", challenge.ManifestID)
	require.NoError(t, err, "a rejected top-up leaves the session active")

	reserve = 1_000_000
	submit(challenge.PaymentURL, signQuote(refresh(), opening.State), http.StatusOK)
}

func TestPayerMetadataQuotes(t *testing.T) {
	legacy, chain, _, _ := newRecipientTestEngine(t)
	payer := paymentTestKey(t)
	deposit := int64(1_000_000)
	fundingReads := 0
	chain.funds = func(_ context.Context, funds pm.PayerFunds) (pm.PayerFunds, error) {
		fundingReads++
		funds.Deposit.SetInt64(deposit)
		return funds, nil
	}
	nodePolicy := pm.PayerPolicy{MaxTicketEV: big.NewRat(30, 1), MaxBatchEV: big.NewRat(112, 1), DepositMultiplier: 1}
	engine, err := NewAdaptivePaymentEngine(legacy.store, chain, legacy.recipient, big.NewInt(760), TicketSizing{
		PayerPolicy: nodePolicy, MeteredTicketSeconds: 3,
	})
	require.NoError(t, err)
	registry, server := reviewServer(t, "http://127.0.0.1:1")
	t.Cleanup(server.Close)
	registry.SetWeiPerUSD(big.NewRat(1, 1))
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "fixed", App: "fixed", Mode: "single-shot",
		RunnerURL: "http://127.0.0.1:1", Capacity: 1, PriceInfo: priceInfo{Price: "40", Currency: "usd", Unit: "fixed"}}))
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "live", App: "live", Mode: "persistent",
		RunnerURL: "http://127.0.0.1:1", Capacity: 1, PriceInfo: priceInfo{Price: "36000", Currency: "usd", Unit: "hour"}}))
	server.SetPayment(engine)

	sign, err := signer.NewService(payer)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sign.Close()) })
	sign.SetPaymentChain(chain)
	signerPolicy := pm.PayerPolicy{MaxTicketEV: big.NewRat(25, 2), MaxBatchEV: big.NewRat(110, 1), DepositMultiplier: 1}
	require.NoError(t, sign.SetPayerPolicy(signerPolicy))
	identity := httptest.NewRecorder()
	sign.ServeHTTP(identity, httptest.NewRequest(http.MethodPost, "/sign-orchestrator-info", nil))
	require.Equal(t, http.StatusOK, identity.Code, identity.Body.String())
	var signerInfo map[string]string
	require.NoError(t, json.Unmarshal(identity.Body.Bytes(), &signerInfo))
	require.Equal(t, payer.Address().Hex(), signerInfo["address"])
	signature, err := hexutil.Decode(signerInfo["signature"])
	require.NoError(t, err)
	require.True(t, (pm.DefaultSigVerifier{}).Verify(payer.Address(), []byte(signerInfo["address"]), signature))
	require.Equal(t, "tev=12&bev=110", signerInfo["metadata"])
	advertisedTicketEV := big.NewRat(12, 1)

	open := func(path string, metadata ...string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		req.Header.Set("Livepeer-Payer-Address", signerInfo["address"])
		for _, value := range metadata {
			req.Header.Add(wire.PayerMetadataHeader, value)
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		return w
	}
	readChallenge := func(t *testing.T, w *httptest.ResponseRecorder, status int) (Challenge, wire.OrchestratorInfo) {
		t.Helper()
		require.Equal(t, status, w.Code, w.Body.String())
		var challenge Challenge
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &challenge))
		encoded, err := base64.StdEncoding.DecodeString(challenge.PaymentParams)
		require.NoError(t, err)
		info, err := wire.DecodeOrchestratorInfo(encoded)
		require.NoError(t, err)
		return challenge, info
	}
	checkQuote := func(t *testing.T, info wire.OrchestratorInfo, fee int64, maxTicketEV, maxBatchEV *big.Rat) int {
		t.Helper()
		params := pm.TicketParams{FaceValue: new(big.Int).SetBytes(info.TicketParams.FaceValue), WinProb: new(big.Int).SetBytes(info.TicketParams.WinProb)}
		ev := new(big.Rat).Mul(new(big.Rat).SetInt(params.FaceValue), params.WinProbRat())
		count, err := pm.RemoteBatchSize(params, big.NewRat(fee, 1), new(big.Rat))
		require.NoError(t, err)
		require.LessOrEqual(t, ev.Cmp(maxTicketEV), 0)
		batchEV := new(big.Rat).Mul(ev, big.NewRat(int64(count), 1))
		require.LessOrEqual(t, batchEV.Cmp(maxBatchEV), 0)
		return count
	}
	maxPair := "x=" + strings.Repeat("a", 62)
	maxHeader := strings.Repeat(maxPair+"&", 7) + "y=" + strings.Repeat("a", 59) + "&z=1"
	require.Len(t, maxPair, 64)
	require.Len(t, maxHeader, 520)

	for _, tt := range []struct {
		path, paymentType string
		fee               int64
	}{{"/apps/fixed/app", "fixed", 40}, {"/apps/live/session", "live", 100}} {
		t.Run(tt.paymentType, func(t *testing.T) {
			readsBefore := fundingReads
			for _, malformed := range [][]string{{""}, {"tev=0"}, {"tev=25%2F2"}, {"tev=1", "bev=2"}, {maxPair + "a"}, {maxHeader + "1"}} {
				w := open(tt.path, malformed...)
				require.Equal(t, http.StatusBadRequest, w.Code)
				require.Contains(t, w.Body.String(), wire.PayerMetadataHeader)
			}
			require.Equal(t, readsBefore, fundingReads)
			w := open(tt.path, fmt.Sprintf("bev=%d", tt.fee-1))
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Contains(t, w.Body.String(), errQuoteUnpayable.Error())
			require.Equal(t, readsBefore, fundingReads, "an unpayable quote skips the funding lookup")

			_, legacyQuote := readChallenge(t, open(tt.path), http.StatusPaymentRequired)
			_, loose := readChallenge(t, open(tt.path, "tev=1000&bev=1000"), http.StatusPaymentRequired)
			require.Equal(t, legacyQuote.TicketParams.WinProb, loose.TicketParams.WinProb)
			checkQuote(t, loose, tt.fee, nodePolicy.MaxTicketEV, nodePolicy.MaxBatchEV)
			_, boundary := readChallenge(t, open(tt.path, maxHeader), http.StatusPaymentRequired)
			require.Equal(t, legacyQuote.TicketParams.WinProb, boundary.TicketParams.WinProb)
			_, ticketOnly := readChallenge(t, open(tt.path, "tev=12"), http.StatusPaymentRequired)
			checkQuote(t, ticketOnly, tt.fee, advertisedTicketEV, nodePolicy.MaxBatchEV)

			challenge, info := readChallenge(t, open(tt.path, signerInfo["metadata"]), http.StatusPaymentRequired)
			count := checkQuote(t, info, tt.fee, advertisedTicketEV, signerPolicy.MaxBatchEV)
			signReq := httptest.NewRequest(http.MethodPost, "/generate-live-payment", bytes.NewReader(mustJSON(t, map[string]any{
				"orchestrator": challenge.PaymentParams, "type": tt.paymentType, "ManifestID": challenge.ManifestID,
			})))
			signed := httptest.NewRecorder()
			sign.ServeHTTP(signed, signReq)
			require.Equal(t, http.StatusOK, signed.Code, signed.Body.String())
			var payment struct{ Payment string }
			require.NoError(t, json.Unmarshal(signed.Body.Bytes(), &payment))
			encoded, err := base64.StdEncoding.DecodeString(payment.Payment)
			require.NoError(t, err)
			batch, err := wire.DecodePayment(encoded)
			require.NoError(t, err)
			require.Len(t, batch.PayerParams, count)

			deposit = 240
			defer func() { deposit = 1_000_000 }()
			refresh := httptest.NewRequest(http.MethodPost, "/refresh-payment", bytes.NewReader(mustJSON(t, map[string]string{
				"sender": signerInfo["address"], "manifest_id": challenge.ManifestID,
			})))
			refresh.Header.Set(wire.PayerMetadataHeader, "tev=1&bev=1")
			w = httptest.NewRecorder()
			server.ServeHTTP(w, refresh)
			fresh, freshInfo := readChallenge(t, w, http.StatusOK)
			require.Equal(t, challenge.ManifestID, fresh.ManifestID)
			require.NotEqual(t, info.TicketParams.FaceValue, freshInfo.TicketParams.FaceValue)
			require.LessOrEqual(t, new(big.Int).SetBytes(freshInfo.TicketParams.FaceValue).Int64(), deposit)
			checkQuote(t, freshInfo, tt.fee, advertisedTicketEV, signerPolicy.MaxBatchEV)
		})
	}
}
