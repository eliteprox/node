package orchestrator

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/observability"
	"github.com/livepeer/node/pm"
	"github.com/livepeer/node/redemption"
)

func appIdentity(id string, item *app) observability.Identity {
	return observability.Identity{App: item.App, AppID: id, Runner: item.owner.ID, Mode: item.Mode}
}

func (r *Registry) identity(id, sid string) observability.Identity {
	r.mu.Lock()
	defer r.mu.Unlock()
	if item := r.apps[id]; item != nil {
		if sess := item.Sessions[sid]; sess != nil {
			return sess.identity
		}
		return appIdentity(id, item)
	}
	return observability.Identity{}
}

func (r *Registry) runnerEvent(id string, item *app, event string) {
	r.metrics.Add("runner_events_total", 1, appIdentity(id, item).Labels().With("event", event))
	if r.logger != nil {
		r.logger.Info("runner state changed", "event", "runner_"+event, "operation", "runner_lifecycle", "runner_id", item.owner.ID, "app_id", id, "app", item.App, "outcome", "success")
	}
}

func (r *Registry) allowAppFailureLog(runnerID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	owner := r.runners[runnerID]
	now := time.Now()
	if owner == nil || now.Before(owner.nextAppFailureLog) {
		return false
	}
	owner.nextAppFailureLog = now.Add(time.Minute)
	return true
}

func (r *Registry) collectMetrics(emit observability.Emit) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, item := range r.apps {
		labels := appIdentity(id, item).Labels()
		ready := r.usable(item) && r.priceAvailable(item)
		emit("runner_registered", 1, labels)
		emit("runner_ready", observability.Bool(ready), labels)
		emit("runner_capacity", float64(item.Capacity), labels)
		available := 0
		if ready {
			available = max(item.Capacity-len(item.Sessions), 0)
		}
		emit("runner_capacity_available", float64(available), labels)
		if !item.owner.Static {
			emit("runner_last_heartbeat_timestamp_seconds", float64(item.owner.Last.Unix()), labels)
		}
		type group struct {
			identity observability.Identity
			pending  bool
		}
		counts := map[group]int{{appIdentity(id, item), false}: 0, {appIdentity(id, item), true}: 0}
		for _, sess := range item.Sessions {
			counts[group{sess.identity, sess.pending}]++
		}
		for key, count := range counts {
			state := "active"
			if key.pending {
				state = "pending"
			}
			emit("runner_sessions", float64(count), key.identity.Labels().With("state", state))
		}
	}
	if r.server != nil {
		r.server.collectMetrics(emit)
	}
}

func (s *Server) collectMetrics(emit observability.Emit) {
	s.mu.Lock()
	control, session := 0, 0
	for _, ch := range s.channels {
		if ch.sessionID == "" {
			control++
		} else {
			session++
		}
	}
	s.mu.Unlock()
	emit("trickle_channels", float64(control), observability.Labels{"kind": "control"})
	emit("trickle_channels", float64(session), observability.Labels{"kind": "session"})
	emit("trickle_buffered_bytes", float64(s.trickleServer.BufferedBytes()), nil)
}

type upstreamObserver struct {
	http.RoundTripper
	metrics  *observability.Metrics
	identity observability.Identity
	kind     string
}

func (t upstreamObserver) RoundTrip(r *http.Request) (*http.Response, error) {
	start := time.Now()
	response, err := t.RoundTripper.RoundTrip(r)
	observability.TrackResponse(r, response)
	labels := t.identity.Labels().With("destination", t.kind)
	outcome := observability.ErrorKind(err)
	if err == nil && response.StatusCode >= 500 {
		outcome = "http_5xx"
	} else if err == nil && response.StatusCode >= 400 {
		outcome = "http_4xx"
	}
	t.metrics.Add("upstream_requests_total", 1, labels.With("outcome", outcome))
	t.metrics.Observe("upstream_response_header_duration_seconds", time.Since(start).Seconds(), labels)
	return response, err
}

// paidReadiness tracks worker completion separately from per-ticket progress.
// A failed ticket cannot make a live worker appear dead.
type paidReadiness struct {
	mu                     sync.Mutex
	completed              time.Time
	workerCompleted        time.Time
	chain, active, storage bool
	snapshot               eth.ChainSnapshot
	interval               time.Duration
	observer               *eth.PaymentObserver
	probeMu                sync.Mutex
	lastRejection          string
}

func (p *paidReadiness) ready(registry *Registry) bool {
	p.probeMu.Lock()
	defer p.probeMu.Unlock()

	p.mu.Lock()
	limit := max(time.Minute, 3*p.interval)
	var reason string
	switch {
	case p.observer != nil:
		reason = p.observer.Status().RecipientRejection
	case !p.chain:
		reason = "chain_check_failed"
	case !p.active:
		reason = "recipient_inactive"
	}

	switch {
	case reason != "":
	case p.completed.IsZero():
		reason = "payment_check_pending"
	case !p.storage:
		reason = "payment_storage_unavailable"
	case time.Since(p.completed) > limit:
		reason = "payment_check_stale"
	case p.workerCompleted.IsZero():
		reason = "redemption_worker_pending"
	case time.Since(p.workerCompleted) > limit:
		reason = "redemption_worker_stale"
	}
	p.mu.Unlock()

	if reason == "" {
		registry.mu.Lock()
		if !registry.rateUntil.IsZero() && !time.Now().Before(registry.rateUntil) {
			reason = "price_feed_stale"
		}
		registry.mu.Unlock()
	}

	if reason != "" && reason != p.lastRejection && registry.logger != nil {
		registry.logger.Warn("payment readiness rejected", "event", "payment_readiness", "operation", "readyz", "outcome", "unavailable", "reason", reason)
	}
	p.lastRejection = reason
	return reason == ""
}

func (p *paidReadiness) check(ctx context.Context, store *RedeemerDB, chain eth.PaymentChain, engine *PaymentEngine, metrics *observability.Metrics, logger *slog.Logger) {
	dbCtx, cancel := context.WithTimeout(ctx, time.Second)
	storageErr := store.CheckStorage(dbCtx)
	if storageErr == nil {
		available, err := store.CapacityAvailable(dbCtx, engine.recipient)
		if err != nil {
			storageErr = err
		} else if !available {
			storageErr = redemption.ErrCapacity
		}
	}
	cancel()
	snapshot, chainErr := chain.Snapshot(ctx)
	active := false
	if chainErr == nil {
		active, chainErr = chain.IsActiveAt(ctx, engine.recipient, snapshot)
	}
	p.mu.Lock()
	changed := p.completed.IsZero() || p.chain != (chainErr == nil) || p.active != active || p.storage != (storageErr == nil)
	p.completed, p.chain, p.active, p.storage = time.Now(), chainErr == nil, active, storageErr == nil
	if chainErr == nil {
		p.snapshot = snapshot
	}
	p.mu.Unlock()
	metrics.Gauge("dependency_healthy", observability.Labels{"dependency": "chain"}).Set(observability.Bool(chainErr == nil && active))
	metrics.Gauge("dependency_healthy", observability.Labels{"dependency": "payment_storage"}).Set(observability.Bool(storageErr == nil))
	if chainErr == nil {
		if snapshot.Block != nil {
			metrics.Gauge("chain_snapshot_block", nil).Set(float64(snapshot.Block.Int64()))
		}
		if snapshot.Round != nil {
			metrics.Gauge("chain_snapshot_round", nil).Set(float64(snapshot.Round.Int64()))
		}
		metrics.Gauge("chain_snapshot_last_success_timestamp_seconds", nil).Set(float64(snapshot.ObservedAt().Unix()))
	}
	if changed {
		logger.Info("payment dependency state changed", "event", "payment_dependencies", "operation", "check", "outcome", map[bool]string{true: "success", false: "unavailable"}[chainErr == nil && active && storageErr == nil])
	}
}

// paymentObservation preserves the public error while identifying its cause.
type paymentObservation struct {
	error
	outcome string
}

func (e paymentObservation) Unwrap() error { return e.error }

func paymentOutcome(err error) string {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return observability.ErrorKind(err)
	}
	if observed, ok := errors.AsType[paymentObservation](err); ok {
		return observed.outcome
	}
	switch {
	case errors.Is(err, errPaymentSessionCapacity), errors.Is(err, errPaymentTicketCapacity):
		return "capacity"
	case errors.Is(err, errPayerReplayCapacity):
		return "payer_replay_capacity"
	case errors.Is(err, ErrFixedAlreadyCharged):
		return "already_charged"
	case errors.Is(err, ErrInsufficientBalance):
		return "insufficient_balance"
	case errors.Is(err, ErrInvalidPayment), errors.Is(err, pm.ErrPayerUnavailable), errors.Is(err, errQuoteUnpayable):
		return "rejected"
	case errors.Is(err, ErrMissingChallenge):
		return "missing_challenge"
	default:
		return observability.ErrorKind(err)
	}
}

func paymentAppOutcome(err error) string {
	switch outcome := paymentOutcome(err); outcome {
	case "rejected", "missing_challenge", "insufficient_balance", "already_charged":
		return "rejected"
	case "cancelled":
		return "client_cancelled"
	case "capacity", "payer_replay_capacity":
		return "capacity"
	default:
		return "error"
	}
}

func (e *PaymentEngine) paymentLabels(appID, manifest string) observability.Labels {
	if appID == "" {
		e.mu.Lock()
		if session := e.sessions[manifest]; session != nil {
			appID = session.appID
		}
		e.mu.Unlock()
	}
	if e.identity == nil {
		return nil
	}
	return e.identity(appID, manifest).Labels()
}

func (e *PaymentEngine) recordPayment(operation string, err error, labels observability.Labels) {
	outcome := paymentOutcome(err)
	e.metrics.Add("payment_operations_total", 1, labels.With("operation", operation).With("outcome", outcome))
	if e.store != nil && e.store.logger != nil && operation != "charge" {
		e.store.logger.Info("payment observed", "event", "payment", "operation", operation, "outcome", outcome, "app", labels["app"], "runner_id", labels["runner_id"], "app_id", labels["app_id"])
	}
}

// Adapted from Mike Zupper's BlueClawNetwork/livepeer-node orchestrator/metrics.go,
// commit 2c2ce3cf8a51f5464ce4961bbb6c2e640f348ae0 (MIT; see LICENSE).
func (e *PaymentEngine) observeDuration(operation string, start time.Time, labels observability.Labels) {
	e.metrics.Observe("payment_operation_duration_seconds", time.Since(start).Seconds(), labels.With("operation", operation))
}
