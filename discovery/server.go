package discovery

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/livepeer/node/destination"
	discovery "github.com/livepeer/node/discovery/shared"
	"github.com/livepeer/node/internal/observability"
)

type discoveryNode struct {
	URL       string    `json:"url"`
	QueriedAt time.Time `json:"queried_at"`
}
type Server struct {
	metrics                          *observability.Metrics
	logger                           *slog.Logger
	mux                              *http.ServeMux
	urls                             []*url.URL
	interval                         time.Duration
	advertiseNodes, advertiseRunners bool
	collector                        *discovery.Collector[discoveryRunner]
}

func discoveryBases(p Params) ([]*url.URL, error) {
	urls := make([]*url.URL, 0, len(p.Nodes))
	seen := map[string]bool{}
	for _, item := range p.Nodes {
		if err := discovery.ValidateURL(item.Value); err != nil {
			return nil, err
		}
		u := item.Value.Clone()
		u.RawPath = strings.TrimRight(u.EscapedPath(), "/")
		u.Path, _ = url.PathUnescape(u.RawPath)
		if !seen[u.String()] {
			seen[u.String()] = true
			urls = append(urls, u)
		}
	}
	return urls, nil
}

// NewServer configures an inventory collector without runner or payment dependencies.
func NewServer(p Params, logger *slog.Logger) (*Server, error) {
	if !p.Listen.IsValid() || !p.MetricsListen.IsValid() {
		return nil, errors.New("--listen and --metrics-listen require IP:port addresses")
	}
	if p.RefreshInterval <= 0 {
		return nil, errors.New("--refresh-interval must be positive")
	}
	if p.MaxFailedRefreshes < 0 {
		return nil, errors.New("--max-failed-refreshes must be nonnegative")
	}
	urls, err := discoveryBases(p)
	if err != nil {
		return nil, err
	}
	policy, err := destination.New("discovery", p.Grants)
	if err != nil {
		return nil, fmt.Errorf("invalid --grants: %w", err)
	}
	client := policy.Client()
	client.Timeout = 3 * time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	metrics := observability.New("discovery")
	s := &Server{metrics: metrics, logger: logger.With("component", "discovery"), mux: http.NewServeMux(),
		urls: urls, interval: p.RefreshInterval,
		advertiseNodes: p.AdvertiseNodes, advertiseRunners: p.AdvertiseRunners,
		collector: &discovery.Collector[discoveryRunner]{Client: client, MaxFailures: max(1, p.MaxFailedRefreshes), Logger: logger.With("component", "discovery"), Observe: metrics.Discovery}}
	endpoints := make([]*url.URL, 0, len(urls))
	for _, base := range urls {
		endpoint := base.Clone()
		endpoint.Path += "/discovery"
		if endpoint.RawPath != "" {
			endpoint.RawPath += "/discovery"
		}
		endpoints = append(endpoints, endpoint)
	}
	s.collector.SetSources(endpoints)
	s.mux.HandleFunc("GET /discovery", s.discovery)
	metrics.Snapshot(s.collector.CollectMetrics)
	metrics.Legacy(func(emit observability.Emit) { emit("discovery_up", 1, nil) })
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.metrics.HTTP(w, r, func(w http.ResponseWriter, r *http.Request) {
		_, pattern := s.mux.Handler(r)
		observability.Operation(r, pattern)
		s.mux.ServeHTTP(w, r)
	})
}

func (s *Server) Close() { s.collector.Close() }

func (s *Server) discovery(w http.ResponseWriter, r *http.Request) {
	body, err := s.discoveryBody(r.Context())
	if err != nil {
		http.Error(w, "cannot encode discovery inventory", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

func (s *Server) discoveryBody(ctx context.Context) ([]byte, error) {
	body, err := json.Marshal(s.discoveryResponse())
	if err != nil {
		return nil, fmt.Errorf("cannot encode discovery inventory: %w", err)
	}
	body = append(body, '\n')
	if len(body) > discovery.MaxBody {
		s.logger.WarnContext(ctx, "discovery response exceeds signer size limit", "response_bytes", len(body), "max_bytes", discovery.MaxBody)
	}
	return body, nil
}

// dump collects one complete inventory on a fresh server, then closes it.
func (s *Server) dump(ctx context.Context, out io.Writer) error {
	defer s.Close()
	collect := len(s.urls) > 0 && (s.advertiseNodes || s.advertiseRunners)
	if collect {
		s.collector.Refresh(ctx, false)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	body, err := s.discoveryBody(ctx)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := out.Write(body)
	if err == nil && n != len(body) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return fmt.Errorf("cannot write discovery inventory: %w", err)
	}
	if collect && !s.collector.Initialized() {
		return errors.New("all discovery sources failed")
	}
	return nil
}

// Run refreshes immediately and periodically until ctx ends. Run it once and
// wait for it to return before closing the server.
func (d *Server) Run(ctx context.Context) {
	if (!d.advertiseNodes && !d.advertiseRunners) || len(d.urls) == 0 {
		return
	}
	d.collector.Run(ctx, d.interval)
}

func (s *Server) discoveryResponse() []discoveryResponseEntry {
	nodes := []discoveryNode{}
	entries := []discoveryEntry{}
	for _, snapshot := range s.collector.Snapshots() {
		if s.advertiseNodes {
			nodes = append(nodes, discoveryNode{URL: strings.TrimSuffix(snapshot.URL, "/discovery"), QueriedAt: snapshot.QueriedAt})
		}
		if s.advertiseRunners {
			entries = append(entries, snapshot.Entries...)
		}
	}
	result := []discoveryResponseEntry{}
	if len(nodes) > 0 {
		result = append(result, discoveryResponseEntry{Nodes: nodes})
	}
	for _, entry := range discovery.Merge(entries) {
		if len(entry.Runners) > 0 {
			result = append(result, discoveryResponseEntry{discoveryEntry: &entry})
		}
	}
	return result
}

// discoveryRunner retains upstream fields and exact numeric values while exposing
// the fields used by the shared codec.
type discoveryRunner struct {
	URL        string `json:"url"`
	App        string `json:"app"`
	ObservedAt string `json:"observed_at"`
	OpenAPIURL string `json:"openapi_url"`
	data       json.RawMessage
}

func validRunnerFields(fields map[string]json.RawMessage, prefix string) bool {
	if fields == nil {
		return false
	}
	for name, value := range fields {
		key := ""
		match := func(canonical string) bool {
			if !strings.EqualFold(name, canonical) {
				return false
			}
			key = canonical
			return true
		}
		switch {
		case prefix == "" && match("observed_at"):
			var stamp time.Time
			if value[0] != '"' || jsonv2.Unmarshal(value, &stamp) != nil {
				return false
			}
		case prefix == "" && match("openapi_url"):
			// The typed field is validated when the record is decoded.
		case prefix == "" && (match("url") || match("app") || match("version") || match("metadata") || match("mode")) ||
			prefix == "gpu" && (match("id") || match("name")) ||
			prefix == "price_info" && (match("currency") || match("unit")):
			if value[0] != '"' {
				return false
			}
		case prefix == "" && (match("capacity") || match("capacity_used") || match("capacity_available")) || prefix == "gpu" && match("vram_mb"):
			if value[0] != '-' && (value[0] < '0' || value[0] > '9') {
				return false
			}
			mantissa, power, _ := strings.Cut(strings.ToLower(string(value)), "e")
			// An absent exponent defaults to zero; Atoi saturates on overflow.
			exponent, _ := strconv.Atoi(power)
			whole, fraction, _ := strings.Cut(mantissa, ".")
			digits := whole + fraction
			zeros := len(digits) - len(strings.TrimRight(digits, "0"))
			if strings.Trim(digits, "-0") != "" && exponent < len(fraction)-zeros {
				return false
			}
		case prefix == "price_info" && (match("price") || match("price_usd")):
			if value[0] != '-' && (value[0] < '0' || value[0] > '9') {
				return false
			}
		case prefix == "" && (match("gpu") || match("price_info")):
			var nested map[string]json.RawMessage
			if jsonv2.Unmarshal(value, &nested) != nil || !validRunnerFields(nested, key) {
				return false
			}
		default:
			continue
		}
		if name != key {
			return false
		}
	}
	return true
}

func (r *discoveryRunner) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if jsonv2.Unmarshal(data, &fields) != nil || !validRunnerFields(fields, "") {
		return errors.New("invalid discovery runner fields")
	}
	type identity discoveryRunner
	var value identity
	if err := jsonv2.Unmarshal(data, &value); err != nil {
		return err
	}
	if value.OpenAPIURL == "" && fields["openapi_url"] != nil {
		delete(fields, "openapi_url")
		data, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		value.data = data
	} else {
		value.data = append(json.RawMessage(nil), data...)
	}
	*r = discoveryRunner(value)
	return nil
}

func (r discoveryRunner) MarshalJSON() ([]byte, error) { return r.data, nil }

func (r discoveryRunner) DiscoveryIdentity() (string, string, string) {
	return r.URL, r.App, r.ObservedAt
}

func (r discoveryRunner) DiscoveryOpenAPIURL() string { return r.OpenAPIURL }

type discoveryEntry = discovery.Entry[discoveryRunner]
type discoveryResponseEntry struct {
	*discoveryEntry
	Nodes []discoveryNode `json:"nodes,omitempty"`
}
