package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/observability"
	"github.com/livepeer/node/internal/test"
	"github.com/livepeer/node/pm"
	"github.com/livepeer/node/pm/wire"
	"github.com/stretchr/testify/require"
)

type snapshotReader struct {
	pm.PaymentChain
	read func(context.Context) (pm.ChainSnapshot, error)
}

func (c snapshotReader) Snapshot(ctx context.Context) (pm.ChainSnapshot, error) { return c.read(ctx) }

func newObservedPaymentChain(t *testing.T, recipient common.Address) (*test.ChainRPC, eth.PaymentChain, func()) {
	t.Helper()
	f := test.NewChainRPC(t)
	f.Update(func(s *test.ChainState) { s.Recipient = recipient })
	rpc, err := eth.OpenRPC(f.URL)
	require.NoError(t, err)
	t.Cleanup(rpc.Close)
	contracts, err := eth.NewContracts(rpc, f.Controller)
	require.NoError(t, err)
	chain := eth.PaymentChain{Contracts: contracts}
	chain.Observer = eth.NewPaymentObserver(chain, true, recipient)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { chain.Observer.Run(ctx); close(done) }()
	stop := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("payment observer did not stop")
		}
	}
	t.Cleanup(stop)
	require.Eventually(t, func() bool { _, err := chain.Snapshot(t.Context()); return err == nil }, time.Second, time.Millisecond)
	return f, chain, stop
}

func TestPaidReadinessUsesCurrentPublication(t *testing.T) {
	f, chain, stop := newObservedPaymentChain(t, common.HexToAddress("0x1234"))
	o := chain.Observer
	snapshot, err := chain.Snapshot(t.Context())
	require.NoError(t, err)
	var logs bytes.Buffer
	p := &paidReadiness{chain: true, active: true, storage: true, completed: time.Now(), workerCompleted: time.Now(), observer: o, snapshot: snapshot}
	registry := NewRegistry("", "http://localhost", time.Second, time.Minute)
	registry.logger = slog.New(slog.NewTextHandler(&logs, nil))
	f.Update(func(s *test.ChainState) {
		s.L1Block++
		s.Hash = common.HexToHash("0xeeee")
		s.Timestamp = uint64(time.Now().Unix())
	})
	require.Eventually(t, func() bool { return o.Status().ObservedAt.After(snapshot.ObservedAt()) }, 7*time.Second, 10*time.Millisecond)
	require.ErrorIs(t, snapshot.Validate(), eth.ErrObservationUnavailable)
	require.True(t, p.ready(registry), "an older heartbeat must not conceal a healthy completed backfill")
	_, store, ticket, direct, _ := newRecoveryTest(t, 15)
	store.readiness = p
	var unknown float64
	store.CollectMetrics(func(name string, value float64, labels observability.Labels) {
		if name == "redemption_queue_tickets" && labels["state"] == "unknown" {
			unknown = value
		}
	})
	require.EqualValues(t, 1, unknown, "a healthy current observer cannot authorize a saved orphaned queue clock")
	ticket.Sig = []byte{99, 2, 3}
	funds := pm.PayerFunds{Snapshot: snapshot, Deposit: big.NewInt(10000), Reserve: new(big.Int)}
	require.ErrorIs(t, store.storeWinningTickets(t.Context(), ticket.PayerAddress, ticket.RecipientRandHash, funds, []*pm.SignedTicket{ticket}, nil), eth.ErrObservationUnavailable)
	count, err := store.WinningTicketCount(ticket.PayerAddress)
	require.NoError(t, err)
	require.Equal(t, 1, count, "invalidated admission must roll back its ticket insert")
	captured := make(chan struct{})
	reader := snapshotReader{read: func(ctx context.Context) (pm.ChainSnapshot, error) {
		s, err := o.Snapshot(ctx)
		close(captured)
		return s, err
	}}
	e, err := newPaymentEngine(store, reader, ticket.Recipient, ticket.FaceValue)
	require.NoError(t, err)
	e.lastSeenBlock.Set(snapshot.Block)
	fillReplayCache(t, e, ticket.PayerAddress, new(big.Int).Add(snapshot.Block, big.NewInt(1)), 1)
	e.mu.Lock()
	pruned := make(chan error, 1)
	go func() { pruned <- e.PruneControlState(t.Context()) }()
	select {
	case <-captured:
	case <-time.After(time.Second):
		e.mu.Unlock()
		t.Fatal("pruner did not capture snapshot")
	}
	stop()
	e.mu.Unlock()
	require.ErrorIs(t, <-pruned, eth.ErrObservationUnavailable)
	require.Equal(t, snapshot.Block, e.lastSeenBlock)
	require.Len(t, e.replayRecords, 1)
	require.Equal(t, 1, e.replayCountByPayer[ticket.PayerAddress])
	direct.Observer = o
	p.check(t.Context(), store, direct, &PaymentEngine{recipient: ticket.Recipient}, observability.New("orchestrator"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.True(t, p.storage, "chain unavailability must not mark healthy storage unavailable")
	require.False(t, p.ready(registry))
	require.Contains(t, logs.String(), "reason=chain_observer_stopped")
}

func TestPaidReadinessLogsRejectionTransitions(t *testing.T) {
	var logs bytes.Buffer
	p := &paidReadiness{chain: true, active: true}
	registry := NewRegistry("", "http://localhost", time.Second, time.Minute)
	registry.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	require.False(t, p.ready(registry))
	p.completed, p.storage = time.Now(), true
	require.False(t, p.ready(registry))
	p.workerCompleted = time.Now()
	for _, check := range []struct{ active, storage bool }{
		{false, true}, // Reject, then suppress the repeat.
		{false, true},
		{true, true},  // Recovery clears suppression.
		{false, true}, // The same failure is logged again.
		{true, false}, // A different failure is logged without recovery.
	} {
		p.active, p.storage = check.active, check.storage
		require.Equal(t, check.active && check.storage, p.ready(registry))
	}
	dec := json.NewDecoder(&logs)
	for _, expected := range []string{"payment_check_pending", "redemption_worker_pending", "recipient_inactive", "recipient_inactive", "payment_storage_unavailable"} {
		var event struct{ Reason string }
		require.NoError(t, dec.Decode(&event))
		require.Equal(t, expected, event.Reason)
	}
	require.ErrorIs(t, dec.Decode(new(any)), io.EOF)
}

func TestRunnerCapacityOutcomes(t *testing.T) {
	for _, paid := range []bool{false, true} {
		name := "unpaid"
		if paid {
			name = "paid"
		}
		t.Run(name, func(t *testing.T) {
			registry, app := reviewServer(t, "http://127.0.0.1:1")
			defer app.Close()
			registry.proxyTemplate = "https://{proxy}.apps.example"
			if paid {
				registry.SetWeiPerUSD(big.NewRat(1, 1))
			}
			require.NoError(t, registry.AddStatic(StaticRunner{ID: "runner", App: "model", Mode: "single-shot", RunnerURL: "http://127.0.0.1:1", Capacity: 1, Proxy: true, PriceInfo: priceInfo{Price: "1", Currency: "usd", Unit: "fixed"}}))
			_, _, _, _, err := registry.ReserveWithID("runner", "held")
			require.NoError(t, err)
			if paid {
				store, err := OpenRedeemerDB(filepath.Join(t.TempDir(), "payments.sqlite"))
				require.NoError(t, err)
				defer store.Close()
				key := paymentTestKey(t)
				engine, err := NewPaymentEngine(store, paymentTestChain{}, key.Address(), big.NewInt(11), big.NewInt(1))
				require.NoError(t, err)
				app.SetPayment(engine)
				_, err = engine.MakeChallenge(t.Context(), "runner", "new", key.Address(), 1, "fixed", registry.service)
				require.NoError(t, err)
			}
			for _, route := range []string{"/apps/runner/app", "/run/runner", "/proxy/runner", "https://runner.apps.example/"} {
				request := httptest.NewRequest("GET", route, nil)
				if route[0] == '/' {
					request.Host = app.apiOrigin.Host
				}
				if paid {
					request.Header.Set("Livepeer-Payment", "pending")
					request.Header.Set("Livepeer-Segment", base64.StdEncoding.EncodeToString(wire.EncodeSegData(wire.SegData{ManifestID: []byte("new"), Auth: wire.AuthToken{SessionID: "new"}})))
				}
				response := httptest.NewRecorder()
				app.ServeHTTP(response, request)
				require.Equal(t, 503, response.Code, response.Body.String())
			}
			require.EqualValues(t, 4, test.MetricSum(t, registry.metrics.Registry, "app_calls_total", map[string]string{"outcome": "capacity"}))
			require.Zero(t, test.MetricSum(t, registry.metrics.Registry, "app_calls_total", map[string]string{"outcome": "error"}))
			require.Zero(t, test.MetricSum(t, registry.metrics.Registry, "upstream_requests_total", nil))
		})
	}
}

func TestUpgradePreservesHalfClose(t *testing.T) {
	for _, clientFirst := range []bool{true, false} {
		name := "backend_first"
		if clientFirst {
			name = "client_first"
		}
		t.Run(name, func(t *testing.T) {
			backendReply := make(chan string, 1)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, rw, err := w.(http.Hijacker).Hijack()
				require.NoError(t, err)
				defer conn.Close()
				require.NoError(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
				_, err = io.WriteString(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: custom\r\n\r\n")
				require.NoError(t, err)
				require.NoError(t, rw.Flush())
				if clientFirst {
					body, err := io.ReadAll(rw)
					require.NoError(t, err)
					_, err = io.WriteString(conn, "reply:"+string(body))
					require.NoError(t, err)
				} else {
					_, err = io.WriteString(conn, "payload")
					require.NoError(t, err)
					require.NoError(t, conn.(interface{ CloseWrite() error }).CloseWrite())
					body, err := io.ReadAll(rw)
					require.NoError(t, err)
					backendReply <- string(body)
				}
			}))
			defer upstream.Close()
			registry, app := reviewServer(t, upstream.URL)
			defer app.Close()
			require.NoError(t, registry.AddStatic(StaticRunner{ID: "runner", App: "model", Mode: "single-shot", RunnerURL: upstream.URL, Capacity: 1}))
			server := httptest.NewServer(app)
			app.apiOrigin = mustURL(t, server.URL)
			defer server.Close()
			u, err := url.Parse(server.URL)
			require.NoError(t, err)
			address, err := net.ResolveTCPAddr("tcp", u.Host)
			require.NoError(t, err)
			conn, err := net.DialTCP("tcp", nil, address)
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, conn.SetDeadline(time.Now().Add(4*time.Second)))
			_, err = io.WriteString(conn, "GET /apps/runner/app HTTP/1.1\r\nHost: "+u.Host+"\r\nConnection: Upgrade\r\nUpgrade: custom\r\n\r\n")
			require.NoError(t, err)
			reader := bufio.NewReader(conn)
			response, err := http.ReadResponse(reader, &http.Request{Method: "GET"})
			require.NoError(t, err)
			require.Equal(t, 101, response.StatusCode)
			if clientFirst {
				_, err = io.WriteString(conn, "payload")
				require.NoError(t, err)
				require.NoError(t, conn.CloseWrite())
				body, err := io.ReadAll(reader)
				require.NoError(t, err)
				require.Equal(t, "reply:payload", string(body))
			} else {
				body, err := io.ReadAll(reader)
				require.NoError(t, err)
				require.Equal(t, "payload", string(body))
				_, err = io.WriteString(conn, "reply:"+string(body))
				require.NoError(t, err)
				require.NoError(t, conn.CloseWrite())
				select {
				case reply := <-backendReply:
					require.Equal(t, "reply:payload", reply)
				case <-time.After(4 * time.Second):
					t.Fatal("backend did not receive the client reply after half-close")
				}
			}
		})
	}
}

func TestApplicationMetricsAndInventory(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Test-Session-ID", r.Header.Get("Livepeer-Session-Id"))
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer upstream.Close()
	registry, app := reviewServer(t, upstream.URL)
	defer app.Close()
	var logs bytes.Buffer
	app.logger = slog.New(slog.NewTextHandler(&logs, nil))
	registry.proxyTemplate = "https://{proxy}.apps.example"
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "other", App: "other", RunnerURL: upstream.URL}))
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "runner", App: "model", Mode: "single-shot", RunnerURL: upstream.URL, Capacity: 1, Proxy: true}))
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "runner_registered", map[string]string{"app": "model"}))
	for _, state := range []string{"pending", "active"} {
		samples := test.MetricSamples(t, registry.metrics.Registry, "runner_sessions", map[string]string{"runner_id": "runner", "state": state})
		require.Len(t, samples, 1)
		require.Zero(t, samples[0].Gauge.GetValue())
	}
	for i, path := range []string{"https://runner.apps.example/apps/other/app", "/apps/runner/app", "/run/runner", "/proxy/runner"} {
		response := httptest.NewRecorder()
		app.ServeHTTP(response, httptest.NewRequest("POST", path, nil))
		require.Equal(t, 503, response.Code)
		if i == 0 {
			sessionID := response.Header().Get("Test-Session-ID")
			require.NotEmpty(t, sessionID)
			require.Contains(t, logs.String(), "status=503 app=model app_id=runner runner_id=runner session_id="+sessionID)
		}
	}
	require.Equal(t, 1, strings.Count(logs.String(), "event=proxy_failed"))
	require.EqualValues(t, 4, test.MetricSum(t, registry.metrics.Registry, "app_calls_total", map[string]string{"app": "model", "outcome": "error"}))
	require.EqualValues(t, 4, test.MetricSum(t, registry.metrics.Registry, "upstream_requests_total", map[string]string{"outcome": "http_5xx"}))
	require.Zero(t, test.MetricSum(t, registry.metrics.Registry, "runner_sessions", nil))
	// Admission rejection is still an application call, but never an upstream attempt.
	for range cap(app.streamSlots) {
		app.streamSlots <- struct{}{}
	}
	app.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/run/runner", nil))
	for range cap(app.streamSlots) {
		<-app.streamSlots
	}
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "app_calls_total", map[string]string{"outcome": "capacity"}))
	require.EqualValues(t, 4, test.MetricSum(t, registry.metrics.Registry, "upstream_requests_total", nil))
	// An application change affects new sessions, never an existing identity.
	registry.mu.Lock()
	registry.apps["runner"].Mode = "persistent"
	registry.mu.Unlock()
	sid, _, _, _, err := registry.Reserve("runner")
	require.NoError(t, err)
	registry.mu.Lock()
	registry.apps["runner"].App = "new-model"
	registry.mu.Unlock()
	require.Equal(t, "model", registry.identity("runner", sid).App)
	registry.ReleaseBySession(sid)
	require.EqualValues(t, 5, test.MetricSum(t, registry.metrics.Registry, "session_ends_total", map[string]string{"app": "model"}))
}

func TestPaidDependencyObservationsRecover(t *testing.T) {
	f, store, ticket, chain, _ := newRecoveryTest(t, 15)
	metrics := observability.New("orchestrator")
	registry := NewRegistry("", "http://localhost", time.Second, time.Minute)
	p := &paidReadiness{interval: time.Second, workerCompleted: time.Now()}
	var events bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&events, nil)).With("component", "orchestrator")
	check := func() {
		p.check(t.Context(), store, chain, &PaymentEngine{recipient: ticket.Recipient}, metrics, logger)
	}
	f.Mu.Lock()
	f.SnapshotError = true
	f.Mu.Unlock()
	_, err := store.db.Exec("PRAGMA query_only=ON")
	require.NoError(t, err)
	check()
	var event map[string]any
	require.NoError(t, json.Unmarshal(events.Bytes(), &event))
	for key, value := range map[string]string{"component": "orchestrator", "event": "payment_dependencies", "operation": "check", "outcome": "unavailable"} {
		require.Equal(t, value, event[key])
	}
	first := events.String()
	check()
	require.Equal(t, first, events.String(), "unchanged dependencies do not repeat the event")
	f.Mu.Lock()
	f.SnapshotError = false
	f.Mu.Unlock()
	_, err = store.db.Exec("PRAGMA query_only=OFF")
	require.NoError(t, err)
	check()
	require.True(t, p.ready(registry))
	var enqueued string
	require.NoError(t, store.db.QueryRow("SELECT enqueued_at FROM winning_tickets WHERE sig=?", ticket.Sig).Scan(&enqueued))
	_, err = store.db.Exec("PRAGMA query_only=ON")
	require.NoError(t, err)
	check()
	require.False(t, p.storage)
	require.False(t, p.ready(registry))
	require.Zero(t, test.MetricSum(t, metrics.Registry, "dependency_healthy", map[string]string{"dependency": "payment_storage"}))
	_, err = store.db.Exec("PRAGMA query_only=OFF")
	require.NoError(t, err)
	check()
	require.True(t, p.storage)
	require.True(t, p.ready(registry))
	var after string
	require.NoError(t, store.db.QueryRow("SELECT enqueued_at FROM winning_tickets WHERE sig=?", ticket.Sig).Scan(&after))
	require.Equal(t, enqueued, after, "health observations must not change accounting state")
	for _, failure := range []string{"snapshot", "active", "worker", "observation", "price"} {
		t.Run(failure, func(t *testing.T) {
			f.Mu.Lock()
			f.SnapshotError, f.ActiveError = failure == "snapshot", failure == "active"
			f.Mu.Unlock()
			if failure == "worker" {
				p.workerCompleted = time.Now().Add(-time.Hour)
			}
			check()
			if failure == "observation" {
				p.completed = time.Now().Add(-time.Hour)
			}
			if failure == "price" {
				registry.rateUntil = time.Now().Add(-time.Second)
			}
			require.False(t, p.ready(registry))
			f.Mu.Lock()
			f.SnapshotError, f.ActiveError = false, false
			f.Mu.Unlock()
			p.workerCompleted, registry.rateUntil = time.Now(), time.Time{}
			check()
			require.True(t, p.ready(registry))
		})
	}
}

func TestUpstreamFailureAfterHeaders(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = w.Write([]byte("short response"))
	}))
	defer upstream.Close()
	registry, app := reviewServer(t, upstream.URL)
	defer app.Close()
	require.NoError(t, registry.AddStatic(StaticRunner{ID: "runner", App: "model", Mode: "single-shot", RunnerURL: upstream.URL, Capacity: 1}))
	response := httptest.NewRecorder()
	app.ServeHTTP(response, httptest.NewRequest("GET", "/apps/runner/app", nil))
	require.Equal(t, 200, response.Code, "the upstream status was already forwarded")
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "app_calls_total", map[string]string{"outcome": "stream_error"}))
	require.EqualValues(t, 1, test.MetricSum(t, registry.metrics.Registry, "stream_errors_total", nil))
	require.Zero(t, test.MetricSum(t, registry.metrics.Registry, "app_calls_in_flight", nil))
}
