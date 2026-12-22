package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/textproto"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"
	"github.com/livepeer/node/internal/test"
	"github.com/stretchr/testify/require"
)

func TestSessionCompletionRoutes(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(sessionCompleteHeader, "now")
		w.Header().Set("X-Result", "preserved")
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = io.WriteString(w, "terminal result")
	}))
	defer upstream.Close()
	for _, tc := range []struct {
		name, template, callbackBody string
		completes                    bool
	}{
		{name: "direct", completes: true},
		{name: "generated", completes: true},
		{name: "alias", completes: true},
		{name: "path template", template: "https://example.com/public/{proxy}", completes: true},
		{name: "host template", template: "https://{proxy}.apps.example.com", completes: true},
		{name: "callback default", callbackBody: `{}`, completes: true},
		{name: "callback explicit", callbackBody: `{"target_url":"` + upstream.URL + `"}`},
		{name: "callback empty", callbackBody: `{"target_url":""}`},
		{name: "callback null", callbackBody: `{"target_url":null}`},
		{name: "single shot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg, node := reviewServer(t, upstream.URL)
			defer node.Close()
			reg.proxyTemplate = tc.template
			runner := StaticRunner{ID: "r", RunnerURL: upstream.URL, App: "test", Proxy: tc.name != "direct"}
			if tc.name == "single shot" {
				runner.Mode = "single-shot"
			}
			require.NoError(t, reg.AddStatic(runner))
			appURL := "https://example.com/apps/r/app"
			if tc.name != "single shot" {
				var sid string
				var err error
				sid, appURL, _, _, err = reg.Reserve("r")
				require.NoError(t, err)
				if tc.callbackBody != "" {
					_, token, _, err := reg.sessionTarget("r", sid)
					require.NoError(t, err)
					create := httptest.NewRequest(http.MethodPost, "/runner/r/session/"+sid+"/proxy", strings.NewReader(tc.callbackBody))
					create.Header.Set("Livepeer-Session-Token", token)
					w := httptest.NewRecorder()
					node.ServeHTTP(w, create)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					var reply struct{ URL string }
					require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
					appURL = reply.URL
				}
			}
			if tc.name == "alias" {
				appURL = strings.Replace(appURL, "/run/", "/proxy/", 1)
			}
			server := httptest.NewServer(node)
			defer server.Close()
			resp, err := server.Client().Do(completionHTTPRequest(t, server.URL, appURL))
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			require.NoError(t, err)
			require.Equal(t, http.StatusUnprocessableEntity, resp.StatusCode)
			require.Equal(t, "terminal result", string(body))
			require.Equal(t, "preserved", resp.Header.Get("X-Result"))
			require.Empty(t, resp.Header.Values(sessionCompleteHeader))
			server.Close() // Wait for proxy cleanup after the response body has been sent.
			_, sessions := reg.Counts()
			if tc.completes || tc.name == "single shot" {
				require.Zero(t, sessions)
			} else {
				require.Equal(t, 1, sessions)
			}
			wantReason := 0
			if tc.completes {
				wantReason = 1
			}
			require.EqualValues(t, wantReason, test.MetricSum(t, reg.metrics.Registry, "session_ends_total", map[string]string{"reason": "app_completed"}))
		})
	}
}

func completionHTTPRequest(t *testing.T, serverURL, appURL string) *http.Request {
	t.Helper()
	app := mustURL(t, appURL)
	req, err := http.NewRequest(http.MethodGet, serverURL+app.RequestURI(), nil)
	require.NoError(t, err)
	req.Host = app.Host
	return req
}

func TestSessionCompletionHeaderIsPrivate(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/echo":
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			for name := range r.Trailer {
				w.Header().Add("X-Request-Trailer", name)
			}
			w.Header()[sessionCompleteHeader] = r.Header.Values(sessionCompleteHeader)
			_, _ = io.WriteString(w, r.Header.Get(sessionCompleteHeader))
		case "/hints":
			w.Header().Set(sessionCompleteHeader, "now")
			w.Header().Set("Link", "</artifact>; rel=preload")
			w.WriteHeader(http.StatusEarlyHints)
			w.Header().Del(sessionCompleteHeader)
			_, _ = io.WriteString(w, "result")
		case "/trailers", "/late-trailers":
			name := sessionCompleteHeader
			if r.URL.Path == "/trailers" {
				w.Header().Set("Trailer", sessionCompleteHeader+", X-Digest")
			} else {
				w.Header().Set("Trailer", "X-Digest")
				name = http.TrailerPrefix + name
			}
			_, _ = io.WriteString(w, "result")
			w.(http.Flusher).Flush()
			w.Header().Set(name, "now")
			w.Header().Set("X-Digest", "checksum")
		case "/progress", "/redirect", "/partial", "/sse", "/duplicate":
			w.Header().Set(sessionCompleteHeader, "now")
			if r.URL.Path == "/sse" {
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			}
			if r.URL.Path == "/duplicate" {
				w.Header().Add(sessionCompleteHeader, "now")
			}
			w.WriteHeader(map[string]int{
				"/progress": http.StatusAccepted, "/redirect": http.StatusFound, "/partial": http.StatusPartialContent,
				"/sse": http.StatusOK, "/duplicate": http.StatusOK,
			}[r.URL.Path])
			_, _ = io.WriteString(w, "result")
		case "/ws":
			upgrader := websocket.Upgrader{}
			conn, err := upgrader.Upgrade(w, r, http.Header{sessionCompleteHeader: {"now"}})
			if err != nil {
				return
			}
			defer conn.Close()
			kind, payload, err := conn.ReadMessage()
			if err == nil {
				_ = conn.WriteMessage(kind, payload)
			}
		}
	}))
	defer upstream.Close()
	reg, node := reviewServer(t, upstream.URL)
	defer node.Close()
	require.NoError(t, reg.AddStatic(StaticRunner{ID: "r", RunnerURL: upstream.URL, App: "test"}))
	sid, appURL, _, _, err := reg.Reserve("r")
	require.NoError(t, err)
	server := httptest.NewServer(node)
	defer server.Close()
	for _, path := range []string{"/echo", "/hints", "/trailers", "/late-trailers", "/progress", "/redirect", "/partial", "/sse", "/duplicate"} {
		t.Run(path, func(t *testing.T) {
			var hints []http.Header
			req := completionHTTPRequest(t, server.URL, appURL+path)
			req.Header.Set(sessionCompleteHeader, "now")
			if path == "/echo" {
				req.Method = http.MethodPost
				req.Body = io.NopCloser(strings.NewReader("request"))
				req.Trailer = http.Header{sessionCompleteHeader: {"now"}, "X-Digest": {"checksum"}}
			}
			req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
				Got1xxResponse: func(_ int, header textproto.MIMEHeader) error {
					hints = append(hints, http.Header(header).Clone())
					return nil
				},
			}))
			resp, err := server.Client().Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.NotEqual(t, http.StatusNotFound, resp.StatusCode)
			require.Empty(t, resp.Header.Values(sessionCompleteHeader))
			require.NotContains(t, resp.Trailer, sessionCompleteHeader, "trailer announcement")
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NotContains(t, resp.Trailer, sessionCompleteHeader, "populated trailers")
			switch path {
			case "/echo":
				require.Empty(t, body, "request header reached the app")
				require.Equal(t, []string{"X-Digest"}, resp.Header.Values("X-Request-Trailer"))
			case "/hints":
				require.Len(t, hints, 1)
				require.Empty(t, hints[0].Values(sessionCompleteHeader))
				require.Equal(t, "</artifact>; rel=preload", hints[0].Get("Link"))
			case "/trailers", "/late-trailers":
				require.Equal(t, "checksum", resp.Trailer.Get("X-Digest"))
			}
		})
	}
	app := mustURL(t, appURL)
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + app.Path + "/ws"
	conn, response, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Host": {app.Host}})
	require.NoError(t, err)
	defer conn.Close()
	require.Empty(t, response.Header.Values(sessionCompleteHeader))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("echo")))
	_, message, err := conn.ReadMessage()
	require.NoError(t, err)
	require.Equal(t, "echo", string(message))
	_, ok := reg.sessionContext("r", sid)
	require.True(t, ok, "private headers on nonterminal responses must not end the session")
}

func TestSessionCompletionArtifactRetryAndClientStop(t *testing.T) {
	var downloads atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/result":
			w.Header().Set(sessionCompleteHeader, "idle")
			_, _ = io.WriteString(w, `{"artifact":"/artifact"}`)
		case "/artifact":
			w.Header().Set("Content-Length", "8")
			if downloads.Add(1) == 1 {
				_, _ = io.WriteString(w, "art")
				return
			}
			_, _ = io.WriteString(w, "artifact")
		}
	}))
	defer upstream.Close()
	reg, node := reviewServer(t, upstream.URL)
	defer node.Close()
	reg.idleTimeout = 30 * time.Second
	require.NoError(t, reg.AddStatic(StaticRunner{ID: "r", RunnerURL: upstream.URL, App: "test", Proxy: true}))
	_, appURL, controlURL, _, err := reg.Reserve("r")
	require.NoError(t, err)
	server := httptest.NewServer(node)
	defer server.Close()
	get := func(path string) ([]byte, error) {
		resp, err := server.Client().Do(completionHTTPRequest(t, server.URL, appURL+path))
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Empty(t, resp.Header.Values(sessionCompleteHeader))
		return io.ReadAll(resp.Body)
	}
	result, err := get("/result")
	require.NoError(t, err)
	require.JSONEq(t, `{"artifact":"/artifact"}`, string(result))
	_, err = get("/artifact")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	artifact, err := get("/artifact")
	require.NoError(t, err)
	require.Equal(t, "artifact", string(artifact))

	stop := completionHTTPRequest(t, server.URL, controlURL+"/stop")
	stop.Method = http.MethodPost
	resp, err := server.Client().Do(stop)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, sessions := reg.Counts()
	require.Zero(t, sessions)
	require.EqualValues(t, 1, test.MetricSum(t, reg.metrics.Registry, "session_ends_total", map[string]string{"reason": "client_stop"}))
}

func completionTestServer(t *testing.T, idleTimeout time.Duration, proxy bool) (*Registry, *Server) {
	t.Helper()
	const upstream = "http://127.0.0.1:1"
	reg, node := reviewServer(t, upstream)
	t.Cleanup(node.Close)
	reg.idleTimeout = idleTimeout
	require.NoError(t, reg.AddStatic(StaticRunner{ID: "r", RunnerURL: upstream, App: "test", Capacity: 1, Proxy: proxy}))
	return reg, node
}

func TestSessionCompletionDelay(t *testing.T) {
	for _, tc := range []struct {
		value       string
		idle, delay time.Duration
	}{
		{" 10s\t", 30 * time.Second, 10 * time.Second},
		{"+1s500ms", 30 * time.Second, 1500 * time.Millisecond},
		{"1m", 30 * time.Second, 30 * time.Second},
		{"9223372036854775806ns1ns", 30 * time.Second, 30 * time.Second},
		// Go 1.27.5 wraps this duration to zero. This case should fail once Go fixes the overflow.
		{"9223372036854775808ns9223372036854775808ns", 30 * time.Second, 0},
		{"idle", 30 * time.Second, 30 * time.Second},
		{"now", 30 * time.Second, 0},
		{"0s", 30 * time.Second, 0},
		{"idle", 0, 0},
		{"10s", 0, 0},
	} {
		t.Run(tc.value+"/"+tc.idle.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg, node := completionTestServer(t, tc.idle, false)
				sid, appURL, _, _, err := reg.Reserve("r")
				require.NoError(t, err)
				ctx, ok := reg.sessionContext("r", sid)
				require.True(t, ok)
				node.runnerTransport.RegisterProtocol("http", roundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusNoContent, Header: http.Header{sessionCompleteHeader: {tc.value}}, Body: http.NoBody}, nil
				}))
				w := httptest.NewRecorder()
				node.ServeHTTP(w, httptest.NewRequest(http.MethodGet, appURL, nil))
				require.Equal(t, http.StatusNoContent, w.Code)
				require.Empty(t, w.Header().Values(sessionCompleteHeader))
				if tc.delay > 0 {
					time.Sleep(tc.delay - time.Nanosecond)
					require.NoError(t, ctx.Err())
					time.Sleep(time.Nanosecond)
					synctest.Wait()
				}
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				require.EqualValues(t, 1, test.MetricSum(t, reg.metrics.Registry, "session_ends_total", map[string]string{"reason": "app_completed"}))
			})
		})
	}
	for _, value := range []string{
		"", "true", "Now", "1", "-1s", "-0.1ns", "999999999999999999999h", "now,now",
		"9223372036854775807ns1ns",
	} {
		_, valid := parseCompletionDelay(value, time.Minute)
		require.False(t, valid, "header value %q", value)
	}
}

func TestSessionCompletionCollectionAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg, node := completionTestServer(t, 30*time.Second, true)
		sid, appURL, _, _, err := reg.Reserve("r")
		require.NoError(t, err)
		ctx, ok := reg.sessionContext("r", sid)
		require.True(t, ok)

		var releases int
		onEvent := reg.onEvent
		reg.onEvent = func(runnerID, appID, event, sid, token string) {
			if event == "released" {
				releases++
			}
			onEvent(runnerID, appID, event, sid, token)
		}
		body, result := io.Pipe()
		defer result.Close()
		var transferErr error
		node.runnerTransport.RegisterProtocol("http", roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/result":
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{sessionCompleteHeader: {"10s"}}, Body: body}, nil
			case "/early-now":
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{sessionCompleteHeader: {"now"}}, Body: http.NoBody}, nil
			case "/repeat":
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{sessionCompleteHeader: {"idle"}}, Body: http.NoBody}, nil
			case "/slow-artifact":
				<-r.Context().Done()
				transferErr = r.Context().Err()
				return nil, transferErr
			case "/failed-artifact":
				return nil, errors.New("upstream connection lost")
			default:
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("artifact"))}, nil
			}
		}))
		get := func(path string) *httptest.ResponseRecorder {
			w := httptest.NewRecorder()
			node.ServeHTTP(w, httptest.NewRequest(http.MethodGet, appURL+path, nil))
			return w
		}
		final := make(chan *httptest.ResponseRecorder, 1)
		go func() { final <- get("/result") }()
		synctest.Wait()
		require.Equal(t, http.StatusOK, get("/early-now").Code)
		time.Sleep(time.Minute)
		require.NoError(t, ctx.Err(), "collection clock starts when forwarding ends")
		_, _, _, _, err = reg.Reserve("r")
		require.ErrorIs(t, err, errRunnerCapacity)
		require.NoError(t, result.CloseWithError(io.ErrUnexpectedEOF))
		require.Equal(t, http.StatusOK, (<-final).Code)

		require.Equal(t, http.StatusBadGateway, get("/failed-artifact").Code)
		require.Equal(t, "artifact", get("/artifact").Body.String())
		slow := make(chan *httptest.ResponseRecorder, 1)
		go func() { slow <- get("/slow-artifact") }()
		synctest.Wait()
		time.Sleep(10*time.Second - time.Nanosecond)
		require.NoError(t, ctx.Err())
		require.Equal(t, http.StatusOK, get("/repeat").Code)
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Equal(t, http.StatusBadGateway, (<-slow).Code)
		require.ErrorIs(t, transferErr, context.Canceled)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
		require.Equal(t, http.StatusNotFound, get("/artifact").Code)
		require.Equal(t, 1, releases)
		require.EqualValues(t, 1, test.MetricSum(t, reg.metrics.Registry, "session_ends_total", map[string]string{"reason": "app_completed"}))
		_, _, _, _, err = reg.Reserve("r")
		require.NoError(t, err)
	})
}

func TestSessionCompletionNowShortensWindow(t *testing.T) {
	for _, tc := range []struct {
		name, initial string
		waitForExpiry bool
	}{
		{name: "idle", initial: "idle"},
		{name: "duration", initial: "10s"},
		{name: "original deadline expires first", initial: "10s", waitForExpiry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg, node := completionTestServer(t, 30*time.Second, false)
				sid, appURL, _, _, err := reg.Reserve("r")
				require.NoError(t, err)
				ctx, ok := reg.sessionContext("r", sid)
				require.True(t, ok)

				body, writer := io.Pipe()
				defer writer.Close()
				node.runnerTransport.RegisterProtocol("http", roundTripFunc(func(r *http.Request) (*http.Response, error) {
					value := "now"
					var responseBody io.ReadCloser = http.NoBody
					if r.URL.Path == "/result" {
						value = tc.initial
					}
					if r.URL.Path == "/finish" {
						responseBody = body
					}
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{sessionCompleteHeader: {value}}, Body: responseBody}, nil
				}))
				get := func(path string) *httptest.ResponseRecorder {
					w := httptest.NewRecorder()
					node.ServeHTTP(w, httptest.NewRequest(http.MethodGet, appURL+path, nil))
					return w
				}
				require.Equal(t, http.StatusOK, get("/result").Code)
				finished := make(chan *httptest.ResponseRecorder, 1)
				go func() { finished <- get("/finish") }()
				synctest.Wait()
				require.Equal(t, http.StatusOK, get("/repeated-now").Code)
				require.NoError(t, ctx.Err(), "the accepted now response is still being proxied")
				if tc.waitForExpiry {
					time.Sleep(10 * time.Second)
					synctest.Wait()
					require.ErrorIs(t, ctx.Err(), context.Canceled, "a stalled now cannot extend the original deadline")
				} else {
					_, err = io.WriteString(writer, "done")
					require.NoError(t, err)
				}
				require.NoError(t, writer.Close())
				w := <-finished
				if !tc.waitForExpiry {
					require.Equal(t, "done", w.Body.String())
				}
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				require.Equal(t, http.StatusNotFound, get("/artifact").Code)
				time.Sleep(time.Minute)
				synctest.Wait()
				require.EqualValues(t, 1, test.MetricSum(t, reg.metrics.Registry, "session_ends_total", map[string]string{"reason": "app_completed"}))
			})
		})
	}
}

func TestSessionCompletionStopAndReuse(t *testing.T) {
	for _, stopAfterResponse := range []bool{false, true} {
		name := "while forwarding"
		if stopAfterResponse {
			name = "with timer armed"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg, node := completionTestServer(t, 30*time.Second, false)
				sid, appURL, controlURL, _, err := reg.ReserveWithID("r", "reused")
				require.NoError(t, err)
				body, result := io.Pipe()
				defer result.Close()
				node.runnerTransport.RegisterProtocol("http", roundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{sessionCompleteHeader: {"10s"}}, Body: body}, nil
				}))
				final := make(chan struct{})
				go func() {
					defer close(final)
					node.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, appURL, nil))
				}()
				synctest.Wait()
				if stopAfterResponse {
					require.NoError(t, result.Close())
					<-final
				}
				stop := httptest.NewRecorder()
				node.ServeHTTP(stop, httptest.NewRequest(http.MethodPost, controlURL+"/stop", nil))
				require.Equal(t, http.StatusOK, stop.Code)
				_, _, _, _, err = reg.ReserveWithID("r", sid)
				require.NoError(t, err)
				if !stopAfterResponse {
					require.NoError(t, result.Close())
					<-final
				}
				time.Sleep(10 * time.Second)
				synctest.Wait()
				ctx, ok := reg.sessionContext("r", sid)
				require.True(t, ok)
				require.NoError(t, ctx.Err())
				require.EqualValues(t, 1, test.MetricSum(t, reg.metrics.Registry, "session_ends_total", map[string]string{"reason": "client_stop"}))
				require.Zero(t, test.MetricSum(t, reg.metrics.Registry, "session_ends_total", map[string]string{"reason": "app_completed"}))
			})
		})
	}
}

func TestSessionCompletionAdmissionChecksDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg, node := completionTestServer(t, time.Minute, false)
		sid, appURL, _, _, err := reg.Reserve("r")
		require.NoError(t, err)
		calls := 0
		node.runnerTransport.RegisterProtocol("http", roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("upstream failed before headers")
			}
			return &http.Response{StatusCode: http.StatusNoContent, Header: http.Header{sessionCompleteHeader: {"10s"}}, Body: http.NoBody}, nil
		}))
		get := func() int {
			w := httptest.NewRecorder()
			node.ServeHTTP(w, httptest.NewRequest(http.MethodGet, appURL, nil))
			return w.Code
		}
		require.Equal(t, http.StatusBadGateway, get())
		time.Sleep(10 * time.Second)
		require.Equal(t, http.StatusNoContent, get())
		reg.mu.Lock()
		stopped := reg.apps["r"].Sessions[sid].completionTimer.Stop()
		reg.mu.Unlock()
		require.True(t, stopped)
		time.Sleep(10 * time.Second)
		require.Equal(t, http.StatusNotFound, get())
		require.Equal(t, 2, calls)
	})
}
