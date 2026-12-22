package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/textproto"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/livepeer/node/destination"
	discovery "github.com/livepeer/node/discovery/shared"
	"github.com/livepeer/node/internal/observability"
	"github.com/livepeer/node/trickle"
)

const (
	maxControlBody        = 1 << 20
	maxTrickleChannels    = 1024
	sessionCompleteHeader = "Livepeer-Session-Complete"
)

type Server struct {
	basePath        string
	runnerOrigin    *url.URL
	apiOrigin       *url.URL
	registry        *Registry
	runnerTransport *http.Transport
	proxyTransport  *http.Transport
	excludedHeaders []string
	excludedCookies []string
	logger          *slog.Logger
	payment         *PaymentEngine
	mux             *http.ServeMux
	mu              sync.Mutex
	channels        map[string]*channel
	o2r             map[string]string
	trickleServer   *trickle.Server
	controlSlots    chan struct{}
	streamSlots     chan struct{}
}

func NewServer(registry *Registry, runnerPolicy, proxyPolicy destination.Policy, logger *slog.Logger) *Server {
	logger = logger.With("component", "orchestrator")
	s := &Server{registry: registry, logger: logger, mux: http.NewServeMux(), channels: map[string]*channel{}, o2r: map[string]string{}}
	serviceURL, _ := url.Parse(registry.service)
	s.basePath = strings.TrimRight(serviceURL.Path, "/")
	s.apiOrigin = serviceURL
	s.runnerOrigin, _ = url.Parse(registry.runnerServiceURL())
	s.runnerOrigin.Path = strings.TrimRight(s.runnerOrigin.Path, "/")
	s.runnerTransport = runnerPolicy.Transport(time.Minute)
	s.proxyTransport = proxyPolicy.Transport(time.Minute)
	// A stalled stream must not take the slot needed to stop or fund it.
	s.controlSlots = make(chan struct{}, 64)
	s.streamSlots = make(chan struct{}, 256)
	s.mux.HandleFunc("POST /runners/heartbeat", s.heartbeat)
	s.mux.HandleFunc("POST /runners/{runner_id}/unregister", s.unregister)
	s.mux.HandleFunc("GET /discovery", s.discovery)
	s.mux.HandleFunc("POST /apps/{app_id}/session", s.reserve)
	s.mux.HandleFunc("POST /apps/{app_id}/session/{session_id}/stop", s.clientStop)
	s.mux.HandleFunc("POST /apps/{app_id}/session/{session_id}/payment", s.sessionPayment)
	s.mux.HandleFunc("POST /refresh-payment", s.refreshPayment)
	s.mux.HandleFunc("POST /runner/{app_id}/session/{session_id}/stop", s.runnerStop)
	s.mux.HandleFunc("POST /runner/{app_id}/session/{session_id}/proxy", s.createProxy)
	s.mux.HandleFunc("POST /runner/{app_id}/session/{session_id}/channels", s.createChannels)
	s.mux.HandleFunc("DELETE /runner/{app_id}/session/{session_id}/channels", s.deleteChannels)
	s.mux.HandleFunc("/apps/{app_id}/session/{session_id}/app", s.proxySession)
	s.mux.HandleFunc("/apps/{app_id}/session/{session_id}/app/{app_path...}", s.proxySession)
	s.mux.HandleFunc("/apps/{app_id}/app", s.proxySingleShot)
	s.mux.HandleFunc("/apps/{app_id}/app/{app_path...}", s.proxySingleShot)
	s.mux.HandleFunc("/proxy/{proxy_id}", s.proxyGenerated)
	s.mux.HandleFunc("/proxy/{proxy_id}/{app_path...}", s.proxyGenerated)
	s.mux.HandleFunc("/run/{proxy_id}", s.proxyGenerated)
	s.mux.HandleFunc("/run/{proxy_id}/{app_path...}", s.proxyGenerated)
	s.trickleServer = trickle.ConfigureServer(trickle.TrickleServerConfig{
		BasePath: "/ai/trickle/", Mux: s.mux, BeforeDelete: s.beforeDeleteChannel,
	})
	registry.mu.Lock()
	registry.logger = logger
	registry.onEvent = s.emitSessionEvent
	registry.server = s
	registry.mu.Unlock()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	call := s.registry.metrics.HTTP(w, r, s.serveHTTP)
	if call.App && call.Outcome == "error" && call.StatusCode() >= 500 && s.registry.allowAppFailureLog(call.Identity.Runner) {
		identity := call.Identity
		s.logger.Warn("app call failed", "event", "proxy_failed", "operation", "proxy", "outcome", call.Outcome,
			"error_kind", "http_5xx", "status", call.StatusCode(), "app", identity.App, "app_id", identity.AppID,
			"runner_id", identity.Runner, "session_id", call.SessionID)
	}
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.Contains(r.URL.Path+"/", "/../") {
		fail(w, http.StatusBadRequest, "invalid path")
		return
	}
	proxyID, appPath := s.registry.matchProxy(r, s.apiOrigin, s.runnerOrigin)
	if proxyID == "" {
		basePath := ""
		for _, candidate := range []string{s.basePath, s.runnerOrigin.Path} {
			if len(candidate) > len(basePath) && strings.HasPrefix(r.URL.Path, candidate+"/") && (candidate == s.runnerOrigin.Path || matchesOrigin(r.Host, s.apiOrigin)) {
				basePath = candidate
			}
		}
		if basePath == "" && s.basePath != "" && s.runnerOrigin.Path != "" {
			fail(w, 404, "route not found")
			return
		}
		if basePath != "" {
			r = r.Clone(r.Context())
			r.URL.Path = strings.TrimPrefix(r.URL.Path, basePath)
			r.URL.RawPath = ""
		}
		runnerRoute := strings.HasPrefix(r.URL.Path, "/runners/") || strings.HasPrefix(r.URL.Path, "/runner/") || strings.HasPrefix(r.URL.Path, "/ai/trickle/")
		if !matchesOrigin(r.Host, s.apiOrigin) && !(runnerRoute && basePath == s.runnerOrigin.Path && s.registry.runnerService != "" && matchesOrigin(r.Host, s.runnerOrigin)) {
			fail(w, http.StatusNotFound, "route not found")
			return
		}
	}
	stream := proxyID != "" || strings.HasPrefix(r.URL.Path, "/ai/trickle/") || strings.HasPrefix(r.URL.Path, "/proxy/") || strings.HasPrefix(r.URL.Path, "/run/") || strings.HasSuffix(r.URL.Path, "/app") || strings.Contains(r.URL.Path, "/app/")
	_, pattern := s.mux.Handler(r)
	observability.Operation(r, pattern)
	if proxyID != "" {
		observability.Operation(r, "generated_proxy")
	}
	// Resolve only known routes before admission so rejected application work is
	// attributed without turning attacker-supplied runner IDs into label values.
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if proxyID == "" && pattern != "" && len(parts) >= 3 && parts[0] == "apps" {
		if parts[2] == "app" {
			observability.App(r, s.registry.identity(parts[1], ""))
		} else if len(parts) >= 5 && parts[2] == "session" && parts[4] == "app" {
			observability.App(r, s.registry.identity(parts[1], parts[3]))
		}
	}
	generated := proxyID
	if generated == "" && pattern != "" && len(parts) >= 2 && (parts[0] == "proxy" || parts[0] == "run") {
		generated = parts[1]
	}
	if generated != "" {
		if s.registry.singleShotProxy(generated) {
			observability.App(r, s.registry.identity(generated, ""))
		} else if _, id, sid, _, ok := s.registry.proxyTarget(generated); ok {
			observability.App(r, s.registry.identity(id, sid))
		}
	}
	if strings.HasPrefix(r.URL.Path, "/ai/trickle/") {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/ai/trickle/"), "/")
		s.mu.Lock()
		ch := s.channels[parts[0]]
		var identity observability.Identity
		if ch != nil {
			identity = ch.identity
		}
		s.mu.Unlock()
		observability.Stream(r, identity, "trickle")
	}
	slots := s.controlSlots
	if stream {
		slots = s.streamSlots
	} else {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(5 * time.Second))
	}
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	default:
		s.registry.metrics.Add("http_admission_rejections_total", 1, observability.Labels{"pool": map[bool]string{true: "stream", false: "control"}[stream]})
		observability.Outcome(r, "capacity")
		fail(w, http.StatusServiceUnavailable, "server busy")
		return
	}
	if proxyID != "" {
		r.SetPathValue("proxy_id", proxyID)
		r.SetPathValue("app_path", appPath)
		s.proxyGenerated(w, r)
		return
	}
	s.mux.ServeHTTP(w, r)
}

func (s *Server) setExcludedHeaders(patterns []string) {
	s.excludedHeaders = patterns
	disableCompression := headerExcluded("Accept-Encoding", patterns)
	s.runnerTransport.DisableCompression = disableCompression
	s.proxyTransport.DisableCompression = disableCompression
}

// Preserve application cookie bytes instead of parsing and reserializing values.
func excludeCookies(header http.Header, names []string) {
	if len(names) == 0 {
		return
	}
	for field, values := range header {
		if !strings.EqualFold(field, "Cookie") {
			continue
		}
		filtered := make([]string, 0, len(values))
		for _, value := range values {
			parts := strings.Split(value, ";")
			kept := parts[:0]
			for _, part := range parts {
				name, _, _ := strings.Cut(part, "=")
				if strings.TrimSpace(part) != "" && !slices.Contains(names, strings.TrimSpace(name)) {
					kept = append(kept, part)
				}
			}
			if value := strings.TrimSpace(strings.Join(kept, ";")); value != "" {
				filtered = append(filtered, value)
			}
		}
		if len(filtered) == 0 {
			delete(header, field)
		} else {
			header[field] = filtered
		}
	}
}

func headerExcluded(name string, patterns []string) bool {
	for _, pattern := range patterns {
		if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
			if strings.HasPrefix(strings.ToLower(name), strings.ToLower(prefix)) {
				return true
			}
		} else if strings.EqualFold(name, pattern) {
			return true
		}
	}
	return false
}

// SetPayment configures the payment engine before the server starts serving.
func (s *Server) SetPayment(engine *PaymentEngine) {
	s.payment = engine
	if engine != nil {
		engine.metrics, engine.identity = s.registry.metrics, s.registry.identity
		engine.registration = s.registry.appRegistration
		engine.store.logger = s.logger
		if engine.store.metrics == nil {
			engine.store.metrics = s.registry.metrics
			engine.store.configure()
			engine.store.metrics.Snapshot(engine.store.CollectMetrics)
		}
	}
}

func (s *Server) Close() {
	s.registry.Close()
	s.runnerTransport.CloseIdleConnections()
	s.proxyTransport.CloseIdleConnections()
}

func writeJSON(w http.ResponseWriter, status int, value any) (int, error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	body, err := json.Marshal(value)
	if err != nil {
		return 0, err
	}
	return w.Write(append(body, '\n'))
}

func fail(w http.ResponseWriter, status int, message any) {
	body := map[string]any{"error": fmt.Sprint(message)}
	var conflict seqConflict
	if err, ok := message.(error); ok && errors.As(err, &conflict) {
		body["seq"] = uint64(conflict)
	}
	writeJSON(w, status, body)
}

func failReservation(w http.ResponseWriter, r *http.Request, status int, err error) {
	if capacityError(err) {
		observability.Outcome(r, "capacity")
	}
	fail(w, status, err.Error())
}

func decode(r *http.Request, value any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(nil, r.Body, maxControlBody))
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("request must contain one JSON object")
	}
	return nil
}

func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	if !s.registry.acceptsHeartbeatCredential(r.Header.Get("Authorization")) {
		w.Header().Set("Connection", "close")
		fail(w, http.StatusUnauthorized, "invalid runner credential")
		return
	}
	var req heartbeatRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, "invalid heartbeat JSON")
		return
	}
	resp, status, err := s.registry.Heartbeat(req, r.Header.Get("Authorization"))
	if err != nil {
		fail(w, status, err)
		return
	}
	if resp.HeartbeatSecret != "" || req.Apps != nil {
		s.registry.mu.Lock()
		current := s.registry.runners[resp.RunnerID]
		credential := r.Header.Get("Authorization")
		if resp.HeartbeatSecret != "" {
			credential = resp.HeartbeatSecret
		}
		if s.registry.closed || current == nil || !equalSecret(current.Credential, credential) {
			s.registry.mu.Unlock()
			fail(w, 503, "runner registration expired")
			return
		}
		s.mu.Lock()
		id := s.o2r[resp.RunnerID]
		if s.channels[id] == nil {
			id = resp.RunnerID + "-" + randomID(10) + "-o2r"
			s.newChannel(id, "o2r", "application/json", resp.RunnerID, "", "").identity = observability.Identity{Runner: current.ID}
			s.o2r[resp.RunnerID] = id
		}
		s.mu.Unlock()
		s.registry.mu.Unlock()
		address := s.registry.runnerServiceURL() + "/ai/trickle/" + id
		resp.O2R = &trickleChannel{Name: "o2r", ChannelName: id, URL: address, MimeType: "application/json"}
	}
	writeJSON(w, status, resp)
}

func (s *Server) emitSessionEvent(runnerID, appID, event, sid, token string) {
	if event == "expired" || event == "unregistered" {
		s.mu.Lock()
		for id, ch := range s.channels {
			if ch.runnerID == runnerID {
				s.closeChannel(id)
			}
		}
		delete(s.o2r, runnerID)
		s.mu.Unlock()
		return
	}
	filterEmpty := func(m map[string]string) map[string]string {
		maps.DeleteFunc(m, func(_, value string) bool { return value == "" })
		return m
	}
	data, err := json.Marshal(filterEmpty(map[string]string{
		"event":         event,
		"app_id":        appID,
		"session":       sid,
		"session_token": token,
		"timestamp":     time.Now().UTC().Format(time.RFC3339Nano),
	}))
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.publishSessionEvent(s.o2r[runnerID], data)
	if event == "released" {
		for id, owned := range s.channels {
			if owned.appID == appID && owned.sessionID == sid {
				s.closeChannel(id)
			}
		}
	}
}

func (s *Server) unregister(w http.ResponseWriter, r *http.Request) {
	status, err := s.registry.Unregister(r.PathValue("runner_id"), r.Header.Get("Authorization"))
	if err != nil {
		fail(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) discovery(w http.ResponseWriter, r *http.Request) {
	if n, _ := writeJSON(w, http.StatusOK, s.registry.Discovery()); n > discovery.MaxBody {
		s.logger.WarnContext(r.Context(), "orchestrator discovery response exceeds signer size limit", "event", "discovery_response", "operation", "discovery", "outcome", "error", "error_kind", "response_limit", "response_bytes", n, "max_bytes", discovery.MaxBody)
	}
}

func (s *Server) reserve(w http.ResponseWriter, r *http.Request) {
	if s.reservePaid(w, r) {
		return
	}
	id, appURL, controlURL, status, err := s.registry.Reserve(r.PathValue("app_id"))
	if err != nil {
		failReservation(w, r, status, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"session_id": id, "app_url": appURL, "control_url": controlURL})
}

func (s *Server) clientStop(w http.ResponseWriter, r *http.Request) {
	status, err := s.registry.release(r.PathValue("app_id"), r.PathValue("session_id"), "", false)
	if err != nil {
		fail(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) runnerStop(w http.ResponseWriter, r *http.Request) {
	status, err := s.registry.release(r.PathValue("app_id"), r.PathValue("session_id"), r.Header.Get("Livepeer-Session-Token"), true)
	if err != nil {
		fail(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) callbackAuthorized(r *http.Request) bool {
	return s.registry.validSessionToken(r.PathValue("app_id"), r.PathValue("session_id"), r.Header.Get("Livepeer-Session-Token"))
}

func (s *Server) createProxy(w http.ResponseWriter, r *http.Request) {
	if !s.callbackAuthorized(r) {
		fail(w, http.StatusUnauthorized, "invalid session token")
		return
	}
	var body struct {
		TargetURL json.RawMessage `json:"target_url"`
	}
	if err := decode(r, &body); err != nil {
		fail(w, http.StatusBadRequest, "invalid proxy JSON")
		return
	}
	var targetURL string
	if body.TargetURL != nil && json.Unmarshal(body.TargetURL, &targetURL) != nil {
		fail(w, http.StatusBadRequest, "invalid proxy JSON")
		return
	}
	proxy := sessionProxy{registeredTarget: body.TargetURL == nil}
	var err error
	if targetURL == "" {
		proxy.target, _, _, err = s.registry.sessionTarget(r.PathValue("app_id"), r.PathValue("session_id"))
	} else {
		proxy.target, err = destination.ParseURL(targetURL)
	}
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	id, err := s.registry.addProxy(r.PathValue("app_id"), r.PathValue("session_id"), r.Header.Get("Livepeer-Session-Token"), proxy)
	if err != nil {
		status := http.StatusForbidden
		if errors.Is(err, errInvalidSessionToken) {
			status = http.StatusUnauthorized
		}
		fail(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"proxy_id": id, "url": s.registry.proxyURL(id)})
}

func (s *Server) proxySession(w http.ResponseWriter, r *http.Request) {
	observability.App(r, s.registry.identity(r.PathValue("app_id"), r.PathValue("session_id")))
	target, token, status, err := s.registry.sessionTarget(r.PathValue("app_id"), r.PathValue("session_id"))
	if err != nil {
		fail(w, status, err.Error())
		return
	}
	control := s.registry.runnerServiceURL() + "/runner/" + url.PathEscape(r.PathValue("app_id")) + "/session/" + url.PathEscape(r.PathValue("session_id"))
	s.proxy(w, r, s.runnerTransport, target, r.PathValue("app_path"), r.PathValue("app_id"), r.PathValue("session_id"), token, control, true)
}

func (s *Server) proxySingleShot(w http.ResponseWriter, r *http.Request) {
	observability.App(r, s.registry.identity(r.PathValue("app_id"), ""))
	if s.proxyPaidSingleShot(w, r) {
		return
	}
	appID := r.PathValue("app_id")
	id, _, _, status, err := s.registry.reserveWithPrice(appID, "session_"+randomID(10), nil, "single-shot")
	if err != nil {
		failReservation(w, r, status, err)
		return
	}
	defer s.registry.ReleaseBySession(id, "completed")
	target, token, status, err := s.registry.sessionTarget(appID, id)
	if err != nil {
		fail(w, status, err.Error())
		return
	}
	control := s.registry.runnerServiceURL() + "/runner/" + url.PathEscape(appID) + "/session/" + id
	s.proxy(w, r, s.runnerTransport, target, r.PathValue("app_path"), appID, id, token, control, false)
}

func (s *Server) proxyGenerated(w http.ResponseWriter, r *http.Request) {
	if s.registry.singleShotProxy(r.PathValue("proxy_id")) {
		r.SetPathValue("app_id", r.PathValue("proxy_id"))
		s.proxySingleShot(w, r)
		return
	}
	target, appID, sid, token, ok := s.registry.proxyTarget(r.PathValue("proxy_id"))
	if !ok {
		fail(w, http.StatusNotFound, "proxy not found")
		return
	}
	observability.App(r, s.registry.identity(appID, sid))
	control := s.registry.runnerServiceURL() + "/runner/" + url.PathEscape(appID) + "/session/" + url.PathEscape(sid)
	transport := s.proxyTransport
	if target.runner {
		transport = s.runnerTransport
	}
	s.proxy(w, r, transport, target.target, r.PathValue("app_path"), appID, sid, token, control, target.registeredTarget)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

var errSessionNotFound = errors.New("session not found")

func (s *Server) proxy(w http.ResponseWriter, r *http.Request, transport http.RoundTripper, target *url.URL, appPath, appID, sid, token, control string, registeredTarget bool) {
	kind := "runner"
	if transport == s.proxyTransport {
		kind = "session_proxy"
	}
	logger := s.logger.With("app_id", appID, "session_id", sid)
	if state := observability.State(r); state != nil {
		logger = logger.With("runner_id", state.Identity.Runner)
		state.SessionID = sid
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	var (
		finish             func()
		admitted           *session
		completionAccepted bool
		completionDelay    time.Duration
	)
	defer func() {
		if finish != nil {
			finish()
		}
	}()
	proxy := &httputil.ReverseProxy{
		ErrorLog: log.New(proxyLog{logger}, "", 0),
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			// ReverseProxy can reject a request before forwarding it. Start
			// accounting here and keep it in flight through the response.
			sess, counted := s.registry.beginProxyRequest(appID, sid, token)
			if sess == nil || sess.ctx.Err() != nil {
				return nil, errSessionNotFound
			}
			admitted = sess
			stop := context.AfterFunc(sess.ctx, func() {
				if stopped, ok := context.Cause(sess.ctx).(runnerStopped); ok {
					// Let the runner finish sending its stop response.
					timer := time.NewTimer(time.Until(stopped.deadline))
					defer timer.Stop()
					select {
					case <-timer.C:
					case <-ctx.Done():
					}
				}
				cancel()
			})
			var forwarded atomic.Bool
			// ReverseProxy forwards informational responses outside ModifyResponse.
			// This trace runs before its forwarding trace.
			trace := &httptrace.ClientTrace{
				Got1xxResponse: func(_ int, header textproto.MIMEHeader) error {
					stripCompletionHeader(http.Header(header))
					return nil
				},
			}
			if counted {
				trace.WroteHeaders = func() { forwarded.Store(true) }
			}
			req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
			finish = func() {
				if errors.Is(context.Cause(sess.ctx), errRunnerUnavailable) {
					observability.Outcome(r, "transport_error")
				} else if sess.ctx.Err() != nil {
					observability.Outcome(r, "session_stopped")
				}
				stop()
				if counted {
					s.registry.endProxyRequest(appID, sess, forwarded.Load())
				}
				if completionAccepted {
					s.registry.startCompletionTimer(appID, sess, completionDelay)
				}
			}
			resp, err := (upstreamObserver{transport, s.registry.metrics, sess.identity, kind}).RoundTrip(req)
			if counted && resp != nil {
				forwarded.Store(true)
			}
			return resp, err
		}),
		ModifyResponse: func(resp *http.Response) error {
			values := resp.Header.Values(sessionCompleteHeader)
			stripCompletionHeader(resp.Header)
			resp.Trailer.Del(sessionCompleteHeader)
			if resp.Body != nil && resp.StatusCode != http.StatusSwitchingProtocols {
				resp.Body = completionTrailerBody{ReadCloser: resp.Body, response: resp}
			}
			if registeredTarget && len(values) == 1 && completionResponse(resp) {
				value := strings.Trim(values[0], " \t")
				delay, valid := parseCompletionDelay(value, s.registry.idleTimeout)
				if valid && s.registry.requestCompletion(appID, admitted, delay, value == "now") {
					completionAccepted, completionDelay = true, delay
				}
			}
			return nil
		},
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			if errors.Is(err, errSessionNotFound) {
				fail(w, http.StatusNotFound, err)
				return
			}
			observability.Outcome(r, "transport_error")
			logger.Warn("runner proxy failed", "event", "proxy_failed", "operation", "proxy", "outcome", "error", "error_kind", "upstream_failure")
			fail(w, http.StatusBadGateway, "runner destination unavailable")
		},
		Rewrite: func(req *httputil.ProxyRequest) {
			u := target.Clone()
			u.RawQuery = target.RawQuery
			if req.In.URL.RawQuery != "" {
				if u.RawQuery != "" {
					u.RawQuery += "&"
				}
				u.RawQuery += req.In.URL.RawQuery
			}
			req.SetURL(u)
			req.Out.URL.Path = strings.TrimRight(target.Path, "/") + "/" + strings.TrimLeft(appPath, "/")
			req.Out.URL.RawPath = ""
			req.Out.URL.RawQuery = u.RawQuery
			req.SetXForwarded()
			req.Out.Header.Set("Livepeer-Runner-Route", appID)
			req.Out.Header.Set("Livepeer-Session-Id", sid)
			req.Out.Header.Set("Livepeer-Session-Token", token)
			req.Out.Header.Set("Livepeer-Session-Control", control)
			stripCompletionHeader(req.Out.Header)
			req.Out.Trailer.Del(sessionCompleteHeader)
			excludeCookies(req.Out.Header, s.excludedCookies)
			for name := range req.Out.Header {
				if headerExcluded(name, s.excludedHeaders) {
					delete(req.Out.Header, name)
				}
			}
		},
	}
	proxy.ServeHTTP(w, r.WithContext(ctx))
}

func completionResponse(resp *http.Response) bool {
	contentType, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	if strings.EqualFold(strings.TrimSpace(contentType), "text/event-stream") {
		return false
	}
	return resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent ||
		(resp.StatusCode >= 400 && resp.StatusCode < 600)
}

func parseCompletionDelay(value string, idleTimeout time.Duration) (time.Duration, bool) {
	switch value {
	case "now":
		return 0, true
	case "idle":
		return idleTimeout, true
	}
	if strings.HasPrefix(value, "-") {
		return 0, false
	}
	delay, err := time.ParseDuration(value)
	if err != nil {
		return 0, false
	}
	return min(delay, idleTimeout), true
}

func stripCompletionHeader(header http.Header) {
	header.Del(sessionCompleteHeader)
	trailers := header.Values("Trailer")
	header.Del("Trailer")
	for _, line := range trailers {
		names := slices.DeleteFunc(strings.Split(line, ","), func(name string) bool {
			return strings.EqualFold(strings.TrimSpace(name), sessionCompleteHeader)
		})
		if len(names) != 0 {
			header.Add("Trailer", strings.Join(names, ","))
		}
	}
}

type completionTrailerBody struct {
	io.ReadCloser
	response *http.Response
}

func (b completionTrailerBody) Close() error {
	err := b.ReadCloser.Close()
	// Transport can populate trailers while reading the body. ReverseProxy closes
	// the body before forwarding the final trailer map.
	b.response.Trailer.Del(sessionCompleteHeader)
	return err
}

// ReverseProxy's internal messages may include transport-provided error text.
type proxyLog struct{ logger *slog.Logger }

func (l proxyLog) Write(p []byte) (int, error) {
	l.logger.Warn("proxy stream interrupted", "event", "proxy_stream", "operation", "proxy", "outcome", "error", "error_kind", "stream_error")
	return len(p), nil
}

func (s *Server) createChannels(w http.ResponseWriter, r *http.Request) {
	if !s.callbackAuthorized(r) {
		fail(w, http.StatusUnauthorized, "invalid session token")
		return
	}
	var body struct {
		Channels []struct {
			Name     string `json:"name"`
			MimeType string `json:"mime_type"`
		} `json:"channels"`
	}
	if err := decode(r, &body); err != nil || len(body.Channels) > 25 {
		fail(w, http.StatusBadRequest, "invalid channels request")
		return
	}
	ctx, ok := s.registry.sessionContext(r.PathValue("app_id"), r.PathValue("session_id"))
	if !ok {
		fail(w, http.StatusNotFound, "session not found")
		return
	}
	identity := s.registry.identity(r.PathValue("app_id"), r.PathValue("session_id"))
	for _, item := range body.Channels {
		if item.Name == "" {
			fail(w, http.StatusBadRequest, "channel name required")
			return
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Release cancels the context before acquiring s.mu for cleanup. Checking
	// it under this lock prevents a late callback from recreating owned data.
	if ctx.Err() != nil {
		fail(w, http.StatusNotFound, "session not found")
		return
	}
	existing := map[string]string{}
	for id, ch := range s.channels {
		if ch.appID == r.PathValue("app_id") && ch.sessionID == r.PathValue("session_id") {
			existing[ch.name] = id
		}
	}
	missing := map[string]string{}
	for _, item := range body.Channels {
		if existing[item.Name] == "" && missing[item.Name] == "" {
			id := "channel_" + randomID(10)
			if validRouteID(item.Name) {
				id += "-" + item.Name
			}
			missing[item.Name] = id
		}
	}
	// Reserve space for one O2R channel per possible runner.
	if len(s.channels)+len(missing) > maxTrickleChannels-maxRunners {
		fail(w, http.StatusServiceUnavailable, "too many channels")
		return
	}
	result := []map[string]string{}
	for _, item := range body.Channels {
		id := existing[item.Name]
		if id == "" {
			id = missing[item.Name]
			if item.MimeType == "" {
				item.MimeType = "application/octet-stream"
			}
			s.newChannel(id, item.Name, item.MimeType, identity.Runner, r.PathValue("app_id"), r.PathValue("session_id")).identity = identity
			existing[item.Name] = id
		}
		ch := s.channels[id]
		address := s.registry.service + "/ai/trickle/" + id
		result = append(result, map[string]string{"name": ch.name, "channel_name": id, "url": address, "internal_url": s.registry.runnerServiceURL() + "/ai/trickle/" + id, "mime_type": ch.mime})
	}
	writeJSON(w, http.StatusOK, map[string]any{"channels": result})
}

func (s *Server) deleteChannels(w http.ResponseWriter, r *http.Request) {
	if !s.callbackAuthorized(r) {
		fail(w, http.StatusUnauthorized, "invalid session token")
		return
	}
	var body struct {
		Channels []string `json:"channels"`
	}
	if err := decode(r, &body); err != nil {
		fail(w, http.StatusBadRequest, "invalid channels request")
		return
	}
	deleted := []string{}
	s.mu.Lock()
	for _, name := range body.Channels {
		for id, ch := range s.channels {
			if ch.appID == r.PathValue("app_id") && ch.sessionID == r.PathValue("session_id") && (id == name || ch.name == name) {
				s.closeChannel(id)
				deleted = append(deleted, name)
			}
		}
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted})
}

func (s *Server) String() string { return fmt.Sprint(s.registry) }
