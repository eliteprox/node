package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/j0sh/boa/pkg/boa"
	discovery "github.com/livepeer/node/discovery/shared"
	"github.com/stretchr/testify/require"
)

func discoveryTestParams(t *testing.T, targets ...string) Params {
	t.Helper()
	p := Params{Listen: boa.HTTPBind{AddrPort: netip.MustParseAddrPort("127.0.0.1:8939")}, MetricsListen: boa.HTTPBind{AddrPort: netip.MustParseAddrPort("127.0.0.1:8940")}, AdvertiseNodes: true, AdvertiseRunners: true, RefreshInterval: 5 * time.Minute, MaxFailedRefreshes: 6, Grants: []string{"127.0.0.1"}}
	for _, target := range targets {
		p.Nodes = append(p.Nodes, boa.Text[*url.URL]{Value: mustURL(t, target)})
	}
	return p
}

func discoveryTestServer(t *testing.T, targets ...string) *Server {
	t.Helper()
	s, err := NewServer(discoveryTestParams(t, targets...), slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	t.Cleanup(s.Close)
	return s
}

const childInventory = `[{"address":"https://child.example","nodes":[{"url":"http://127.0.0.1:1"}],"runners":[{"url":"https://child.example/app","app":"test","mode":"single-shot","observed_at":"1999-01-01T00:00:00.123+00:00"}, {"url":"bad"}]},{"address":"https://transitive.example","runners":[{"url":"https://transitive.example/app","app":"test","observed_at":"1998-12-31T00:00:00Z"}]}]`

func TestDiscoverySourcePolicy(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		require.Equal(t, "/deployment/discovery", r.URL.Path)
		require.Empty(t, r.URL.RawQuery)
		if calls.Load() > 1 {
			http.Redirect(w, r, "/unconfigured/discovery", http.StatusFound)
			return
		}
		io.WriteString(w, strings.ReplaceAll(childInventory, "http://127.0.0.1:1", "http://"+r.Host+"/unconfigured"))
	}))
	defer upstream.Close()
	s := discoveryTestServer(t, upstream.URL+"/deployment")
	s.collector.MaxFailures = 1
	s.collector.Refresh(t.Context(), false)
	require.Len(t, s.discoveryResponse(nil), 3)
	require.Equal(t, upstream.URL+"/deployment", s.discoveryResponse(nil)[0].Nodes[0].URL)
	s.collector.Refresh(t.Context(), false)
	require.Empty(t, s.discoveryResponse(nil))
	require.Equal(t, int32(2), calls.Load(), "neither redirects nor advertised nodes may be followed")
}

type discoveryRoundTrip func(*http.Request) (*http.Response, error)

func (f discoveryRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDiscoveryWorkerSchedulingAndCancellation(t *testing.T) {
	for _, flags := range []struct{ nodes, runners bool }{{true, true}, {true, false}, {false, true}, {false, false}} {
		t.Run(fmt.Sprintf("nodes=%t/runners=%t", flags.nodes, flags.runners), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := discoveryTestServer(t, "https://child.example")
				s.advertiseNodes, s.advertiseRunners = flags.nodes, flags.runners
				require.Empty(t, s.discoveryResponse(nil))
				snapshot := func() discovery.Snapshot[discoveryRunner] { return s.collector.Snapshots()[0] }
				var calls atomic.Int32
				var stall atomic.Bool
				s.collector.Client.Transport = discoveryRoundTrip(func(r *http.Request) (*http.Response, error) {
					calls.Add(1)
					if stall.Load() {
						<-r.Context().Done()
						return nil, r.Context().Err()
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(childInventory))}, nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan struct{})
				go func() { defer close(done); s.Run(ctx) }()
				synctest.Wait()
				result := s.discoveryResponse(nil)
				wantEntries := 0
				if flags.nodes {
					wantEntries++
					require.Len(t, result[0].Nodes, 1)
					require.Nil(t, result[0].discoveryEntry)
				}
				if flags.runners {
					wantEntries += 2
				}
				require.Len(t, result, wantEntries)
				if !flags.nodes && !flags.runners {
					<-done
					require.Zero(t, calls.Load())
					return
				}
				require.Equal(t, int32(1), calls.Load())
				queried := snapshot().QueriedAt
				require.False(t, queried.IsZero())
				time.Sleep(5 * time.Minute)
				synctest.Wait()
				require.Equal(t, int32(2), calls.Load())
				require.True(t, snapshot().QueriedAt.After(queried))
				stall.Store(true)
				time.Sleep(5 * time.Minute)
				synctest.Wait()
				time.Sleep(3 * time.Second)
				synctest.Wait()
				require.Equal(t, 1, snapshot().Failures)
				time.Sleep(5*time.Minute - 3*time.Second)
				synctest.Wait()
				cancel()
				synctest.Wait()
				<-done
				require.Equal(t, 1, snapshot().Failures, "shutdown must not count as failure")
			})
		})
	}
}

func TestDiscoveryBoundedConcurrencyAndPartialResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		targets := make([]string, 12)
		for i := range targets {
			targets[i] = fmt.Sprintf("https://child%d.example", i)
		}
		s := discoveryTestServer(t, targets...)
		release, slow := make(chan struct{}), make(chan struct{})
		var active, maxActive, calls atomic.Int32
		s.collector.Client.Transport = discoveryRoundTrip(func(r *http.Request) (*http.Response, error) {
			n := active.Add(1)
			for old := maxActive.Load(); n > old; old = maxActive.Load() {
				if maxActive.CompareAndSwap(old, n) {
					break
				}
			}
			calls.Add(1)
			<-release
			if r.URL.Host == "child0.example" {
				<-slow
			}
			active.Add(-1)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("[]"))}, nil
		})
		go s.collector.Refresh(t.Context(), false)
		synctest.Wait()
		require.Equal(t, int32(5), active.Load())
		close(release)
		synctest.Wait()
		partial := s.discoveryResponse(nil)
		close(slow)
		synctest.Wait()
		require.NotEmpty(t, partial)
		require.Len(t, partial[0].Nodes, 11, "completed sources are visible while another source stalls")
		require.Equal(t, int32(12), calls.Load())
		require.LessOrEqual(t, maxActive.Load(), int32(5))
		require.Len(t, s.discoveryResponse(nil)[0].Nodes, 12)
	})
}

func TestDiscoverySources(t *testing.T) {
	const base = "https://child.example"
	const catalog = base + "/catalog?orchestrator="
	sources := []string{base, base + "/", base + "/deploy%2F/", base + "/deploy%2F", catalog + "a", catalog + "a", catalog + "b"}
	s := discoveryTestServer(t, sources...)
	requests := make(chan string, len(sources))
	s.collector.Client.Transport = discoveryRoundTrip(func(r *http.Request) (*http.Response, error) {
		requests <- r.URL.RequestURI()
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("[]"))}, nil
	})
	s.collector.Refresh(t.Context(), false)
	close(requests)
	var queried []string
	for uri := range requests {
		queried = append(queried, uri)
	}
	require.ElementsMatch(t, []string{"/discovery", "/deploy%2F/discovery", "/catalog?orchestrator=a", "/catalog?orchestrator=b"}, queried)
}

func TestDiscoveryFailureThreshold(t *testing.T) {
	for _, threshold := range []int{0, 1, 2} {
		t.Run(fmt.Sprint(threshold), func(t *testing.T) {
			p := discoveryTestParams(t, "https://child.example")
			p.MaxFailedRefreshes = threshold
			s, err := NewServer(p, slog.New(slog.NewTextHandler(io.Discard, nil)))
			require.NoError(t, err)
			defer s.Close()
			status := http.StatusOK
			s.collector.Client.Transport = discoveryRoundTrip(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(childInventory))}, nil
			})
			s.collector.Refresh(t.Context(), false)
			require.Len(t, s.discoveryResponse(nil), 3)
			status = http.StatusServiceUnavailable
			for failure := 1; failure <= max(1, threshold); failure++ {
				s.collector.Refresh(t.Context(), false)
				require.Equal(t, failure < threshold, len(s.discoveryResponse(nil)) > 1)
				require.Equal(t, failure >= threshold, len(s.collector.Snapshots()) == 0)
			}
			require.Empty(t, s.discoveryResponse(nil))
		})
	}
}

func TestDiscoveryPreservesWholeRecords(t *testing.T) {
	const record = `{"url":"https://orch.example/apps/runner/session","app":"test","observed_at":"2000-01-01T00:00:00.123+00:00","mode":"persistent","capacity":4,"capacity_used":1,"capacity_available":3,"gpu":{"id":"0","name":"H100","vram_mb":80000},"price_info":{"price":123456789012345678901234567890,"price_usd":0.123456789012345678901234567890123456,"currency":"wei","unit":"tokens"},"extension":{"value":9007199254740993,"ratio":1.2300e+04}}`
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		owner, runner := "https://orch.example", record
		switch r.URL.Path {
		case "/old/discovery":
			owner = "https://old-owner.example"
			runner = strings.ReplaceAll(runner, "2000-01-01", "1999-01-01")
		case "/tie/discovery":
			runner = strings.ReplaceAll(runner, `"app":"test"`, `"app":"tie"`)
		}
		runner += `,{"url":"https://invalid.example/app","app":"test","observed_at":"2000-01-01T00:00:00Z","price_info":{"price":"1"}}`
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `[{"address":"`+owner+`","runners":[`+runner+`]}]`)
	}))
	defer upstream.Close()
	s := discoveryTestServer(t, upstream.URL+"/old", upstream.URL+"/child", upstream.URL+"/tie")
	var dumped bytes.Buffer
	require.NoError(t, s.dump(t.Context(), &dumped))
	require.Equal(t, int32(3), calls.Load())
	server := httptest.NewServer(s)
	defer server.Close()
	schema := discoverySchema(t)
	for range 2 {
		response, err := server.Client().Get(server.URL + "/discovery")
		require.NoError(t, err)
		data, err := io.ReadAll(response.Body)
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.Equal(t, "application/json", response.Header.Get("Content-Type"))
		require.NoError(t, validateDiscoveryJSON(t, schema, data))
		require.Equal(t, dumped.String(), string(data), "dump and HTTP share the same snapshot and encoding")
		var result []map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(data, &result))
		require.Len(t, result, 2)
		require.NotContains(t, result[0], "address")
		var nodes []discoveryNode
		require.NoError(t, json.Unmarshal(result[0]["nodes"], &nodes))
		require.Len(t, nodes, 3)
		require.Equal(t, upstream.URL+"/old", nodes[0].URL)
		require.Equal(t, `"https://orch.example"`, string(result[1]["address"]))
		require.NotContains(t, result[1], "orchestrator")
		// Compare raw JSON to retain unknown fields and exact numeric tokens.
		require.Equal(t, "["+record+"]", string(result[1]["runners"]))
	}
}

func TestDiscoveryEmptyInventory(t *testing.T) {
	s := discoveryTestServer(t)
	server := httptest.NewServer(s)
	defer server.Close()
	response, err := server.Client().Get(server.URL + "/discovery")
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, "application/json", response.Header.Get("Content-Type"))
	data, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.JSONEq(t, `[]`, string(data))
	require.NoError(t, validateDiscoveryJSON(t, discoverySchema(t), data))
}

func TestDiscoveryGPUFilter(t *testing.T) {
	const h100 = `{"url":"https://a.example/h100","app":"test","observed_at":"2000-01-01T00:00:00Z","gpu":{"id":"0","name":" NVIDIA H100 80GB HBM3 ","vram_mb":81559}}`
	const l40s = `{"url":"https://a.example/l40s","app":"test","observed_at":"2000-01-01T00:00:00Z","gpu":{"name":"NVIDIA L40S"}}`
	const cpu = `{"url":"https://b.example/cpu","app":"test","observed_at":"2000-01-01T00:00:00Z"}`
	const unnamed = `{"url":"https://b.example/unnamed","app":"test","observed_at":"2000-01-01T00:00:00Z","gpu":{"id":"1"}}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Empty(t, r.URL.RawQuery)
		_, _ = io.WriteString(w, `[{"address":"https://a.example","runners":[`+h100+`,`+l40s+`]},{"address":"https://b.example","runners":[`+cpu+`,`+unnamed+`]}]`)
	}))
	defer upstream.Close()
	s := discoveryTestServer(t, upstream.URL)
	s.collector.Refresh(t.Context(), false)
	server := httptest.NewServer(s)
	defer server.Close()
	schema := discoverySchema(t)
	for _, test := range []struct {
		query   string
		runners []string
	}{
		{"", []string{h100, l40s, cpu, unnamed}},
		{"other=x", []string{h100, l40s, cpu, unnamed}},
		{"gpu=H100", []string{h100}},
		{"gpu=" + url.QueryEscape("nvidia h100 80gb hbm3"), []string{h100}},
		{"gpu=l40s&gpu=H100", []string{h100, l40s}},
		{"gpu=", []string{cpu, unnamed}},
		{"gpu=+", []string{cpu, unnamed}},
		{"gpu=A100", nil},
		// Malformed pairs are dropped, but a gpu filter given only malformed values matches nothing.
		{"x=%zz", []string{h100, l40s, cpu, unnamed}},
		{"gpu=H100&x=%zz", []string{h100}},
		{"gpu=%zz", nil},
		{"gpu=H100;x", nil},
		{"x=1;gpu=H100", nil},
	} {
		response, err := server.Client().Get(server.URL + "/discovery?" + test.query)
		require.NoError(t, err)
		data, err := io.ReadAll(response.Body)
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode, test.query)
		require.NoError(t, validateDiscoveryJSON(t, schema, data))
		var result []map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(data, &result))
		require.Contains(t, result[0], "nodes", "node metadata does not depend on filters")
		var runners []string
		for _, entry := range result[1:] {
			var records []json.RawMessage
			require.NoError(t, json.Unmarshal(entry["runners"], &records))
			require.NotEmpty(t, records, test.query)
			for _, record := range records {
				runners = append(runners, string(record))
			}
		}
		require.Equal(t, test.runners, runners, test.query)
	}
}

func TestDiscoveryPrivateSourcesRequireGrants(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, childInventory)
	}))
	defer upstream.Close()
	for _, granted := range []bool{false, true} {
		t.Run(fmt.Sprint(granted), func(t *testing.T) {
			p := discoveryTestParams(t, upstream.URL)
			if !granted {
				p.Grants = nil
			}
			s, err := NewServer(p, slog.New(slog.NewTextHandler(io.Discard, nil)))
			require.NoError(t, err)
			defer s.Close()
			calls.Store(0)
			s.collector.Refresh(t.Context(), false)
			require.Equal(t, granted, calls.Load() > 0)
			require.Equal(t, granted, len(s.discoveryResponse(nil)) > 1)
		})
	}
}

func TestDiscoveryDumpWaitsForTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := discoveryTestServer(t, "https://fast.example", "https://slow.example")
		s.interval = time.Nanosecond
		var logs, out bytes.Buffer
		s.collector.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		var calls, writes atomic.Int32
		s.collector.Client.Transport = discoveryRoundTrip(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			if r.URL.Host == "slow.example" {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("[]"))}, nil
		})
		done := make(chan error, 1)
		go func() {
			done <- s.dump(t.Context(), dumpWriter(func(data []byte) (int, error) {
				writes.Add(1)
				return out.Write(data)
			}))
		}()
		synctest.Wait()
		require.Equal(t, int32(2), calls.Load())
		require.Zero(t, writes.Load(), "dump waits for the last request")
		time.Sleep(3 * time.Second)
		synctest.Wait()
		require.NoError(t, <-done)
		require.Equal(t, int32(1), writes.Load())
		require.Contains(t, logs.String(), "error_kind=timeout")
		var entries []struct{ Nodes []discoveryNode }
		require.NoError(t, json.Unmarshal(out.Bytes(), &entries))
		require.Len(t, entries, 1)
		require.Len(t, entries[0].Nodes, 1)
		require.Equal(t, "https://fast.example", entries[0].Nodes[0].URL)
		time.Sleep(time.Hour)
		synctest.Wait()
		require.Equal(t, int32(2), calls.Load(), "dump never refreshes periodically")
	})
}

func TestDiscoveryDumpCancellation(t *testing.T) {
	for _, alreadyCanceled := range []bool{false, true} {
		t.Run(fmt.Sprint(alreadyCanceled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := discoveryTestServer(t, "https://child.example")
				var active atomic.Int32
				s.collector.Client.Transport = discoveryRoundTrip(func(r *http.Request) (*http.Response, error) {
					active.Add(1)
					defer active.Add(-1)
					<-r.Context().Done()
					return nil, r.Context().Err()
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if alreadyCanceled {
					cancel()
				}
				var out bytes.Buffer
				done := make(chan error, 1)
				go func() { done <- s.dump(ctx, &out) }()
				synctest.Wait()
				if !alreadyCanceled {
					require.Equal(t, int32(1), active.Load())
					cancel()
					synctest.Wait()
				}
				require.ErrorIs(t, <-done, context.Canceled)
				require.Zero(t, active.Load(), "pending requests are joined before returning")
				require.Empty(t, out.String())
			})
		})
	}
}

type dumpWriter func([]byte) (int, error)

func (f dumpWriter) Write(data []byte) (int, error) { return f(data) }

func TestDiscoveryDumpOutputErrors(t *testing.T) {
	writeErr := errors.New("output unavailable")
	for _, want := range []error{writeErr, io.ErrShortWrite} {
		t.Run(want.Error(), func(t *testing.T) {
			s := discoveryTestServer(t, "https://child.example")
			s.collector.Client.Transport = discoveryRoundTrip(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader(""))}, nil
			})
			calls := 0
			err := s.dump(t.Context(), dumpWriter(func(data []byte) (int, error) {
				calls++
				require.Equal(t, "[]\n", string(data))
				if want == io.ErrShortWrite {
					return 1, nil
				}
				return 0, writeErr
			}))
			require.ErrorIs(t, err, want, "output errors take precedence over total source failure")
			require.Equal(t, 1, calls)
		})
	}
}

// The served inventory is warned about against the signers' default limit, even
// when this service reads its sources under a raised MaxBody.
func TestDiscoveryDumpOversizedOutput(t *testing.T) {
	var logs, out bytes.Buffer
	params := discoveryTestParams(t, "https://a.example", "https://b.example")
	params.MaxBody = 4 * discovery.MaxBody
	s, err := NewServer(params, slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, err)
	defer s.Close()
	s.collector.Client.Transport = discoveryRoundTrip(func(r *http.Request) (*http.Response, error) {
		body := fmt.Sprintf(`[{"address":"https://orch.example","runners":[{"url":%q,"app":"test","observed_at":"2000-01-01T00:00:00Z","extension":%q}]}]`, r.URL.String(), strings.Repeat("x", discovery.MaxBody*3/5))
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	require.NoError(t, s.dump(t.Context(), &out))
	require.Greater(t, out.Len(), discovery.MaxBody)
	require.True(t, json.Valid(out.Bytes()))
	require.Contains(t, logs.String(), "discovery response exceeds default signer size limit")
}

// A configured MaxBody lowers the limit source responses are read under: one
// source answer is refused while another under the limit is kept.
func TestDiscoveryConfiguredResponseLimit(t *testing.T) {
	params := discoveryTestParams(t, "https://a.example", "https://b.example")
	params.MaxBody = 1 << 20
	var logs bytes.Buffer
	s, err := NewServer(params, slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, err)
	defer s.Close()
	s.collector.Client.Transport = discoveryRoundTrip(func(r *http.Request) (*http.Response, error) {
		fill := 2 << 20
		if strings.HasSuffix(r.URL.Host, "b.example") {
			fill = 100
		}
		body := fmt.Sprintf(`[{"address":"https://orch.example","runners":[{"url":%q,"app":"test","observed_at":"2000-01-01T00:00:00Z","extension":%q}]}]`, r.URL.String(), strings.Repeat("x", fill))
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	var out bytes.Buffer
	require.NoError(t, s.dump(t.Context(), &out))
	require.True(t, json.Valid(out.Bytes()))
	require.Contains(t, out.String(), "https://b.example/discovery", "the source under the configured limit is kept")
	require.NotContains(t, out.String(), "https://a.example/discovery", "the source over the configured limit is refused")
	require.NotContains(t, logs.String(), "exceeds default signer size limit", "the served inventory is under the signers' default limit")
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err)
	return u
}
