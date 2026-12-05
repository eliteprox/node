package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

const maxTokenRequest = 8 << 20

type tokenMeterKey struct{}

type tokenMeter struct {
	engine   *PaymentEngine
	manifest string
	grace    time.Duration
	cancel   context.CancelFunc
}

func prepareTokenStream(r *http.Request) error {
	if r.Body == nil {
		return errors.New("token priced requests must stream")
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxTokenRequest+1))
	_ = r.Body.Close()
	if err != nil {
		return errors.New("token priced request could not be read")
	}
	if len(body) > maxTokenRequest {
		return errors.New("token priced request exceeds 8MiB")
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		return errors.New("token priced request must be a JSON object")
	}
	streaming, _ := payload["stream"].(bool)
	if !streaming {
		return errors.New("token priced requests must stream")
	}
	payload["stream_options"] = map[string]any{"include_usage": true, "continuous_usage_stats": true}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return errors.New("token priced request must be a JSON object")
	}
	r.Body = io.NopCloser(bytes.NewReader(encoded))
	r.ContentLength = int64(len(encoded))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(encoded)), nil
	}
	return nil
}

func (m *tokenMeter) wrap(body io.ReadCloser) io.ReadCloser {
	return &meteringBody{upstream: body, meter: m, grace: m.grace}
}

// meteringBody releases each SSE event only after its new tokens are debited.
type meteringBody struct {
	upstream io.ReadCloser
	meter    *tokenMeter
	grace    time.Duration
	pending  []byte
	buf      []byte
	lastIn   int64
	lastOut  int64
	sawUsage bool
	done     bool
	failed   bool
}

func (b *meteringBody) Read(p []byte) (int, error) {
	if len(b.pending) > 0 {
		n := copy(p, b.pending)
		b.pending = b.pending[n:]
		return n, nil
	}
	if b.done {
		return 0, io.EOF
	}
	event, err := b.nextEvent()
	if err != nil && !errors.Is(err, io.EOF) {
		return b.fail(p, err)
	}
	if event == nil {
		if !b.sawUsage {
			return b.fail(p, errors.New("completion did not report token usage"))
		}
		b.done = true
		return 0, io.EOF
	}
	if err := b.debit(event); err != nil {
		return b.fail(p, err)
	}
	b.pending = append([]byte(nil), event...)
	n := copy(p, b.pending)
	b.pending = b.pending[n:]
	return n, nil
}

func (b *meteringBody) fail(p []byte, err error) (int, error) {
	if !b.failed {
		b.failed = true
		b.done = true
		if b.meter.cancel != nil {
			b.meter.cancel()
		}
		_ = b.upstream.Close()
		message, _ := json.Marshal(map[string]any{"error": map[string]string{"message": err.Error()}})
		b.pending = append([]byte("data: "), message...)
		b.pending = append(b.pending, []byte("\n\n")...)
	}
	if len(b.pending) == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.pending)
	b.pending = b.pending[n:]
	return n, nil
}

func (b *meteringBody) Close() error { return b.upstream.Close() }

func (b *meteringBody) nextEvent() ([]byte, error) {
	for {
		if index := bytes.Index(b.buf, []byte("\n\n")); index >= 0 {
			event := append([]byte(nil), b.buf[:index+2]...)
			b.buf = b.buf[index+2:]
			return event, nil
		}
		chunk := make([]byte, 4096)
		n, err := b.upstream.Read(chunk)
		if n > 0 {
			b.buf = append(b.buf, chunk[:n]...)
			continue
		}
		if errors.Is(err, io.EOF) {
			if len(bytes.TrimSpace(b.buf)) == 0 {
				return nil, io.EOF
			}
			return nil, errors.New("completion stream ended without token usage")
		}
		if err != nil {
			return nil, err
		}
	}
}

func (b *meteringBody) debit(event []byte) error {
	payload, ok := eventUsage(event)
	if !ok {
		return nil
	}
	input, output, present, err := usageCounts(payload)
	if err != nil {
		return err
	}
	if !present {
		return errors.New("completion chunk did not report token usage")
	}
	if input < b.lastIn || output < b.lastOut {
		return errors.New("completion token counts went backwards")
	}
	deltaIn, deltaOut := input-b.lastIn, output-b.lastOut
	if err := b.charge(deltaIn, deltaOut); err != nil {
		return err
	}
	b.lastIn, b.lastOut = input, output
	b.sawUsage = true
	return nil
}

func (b *meteringBody) charge(input, output int64) error {
	if input == 0 && output == 0 {
		return nil
	}
	deadline := time.Now().Add(b.grace)
	var seen uint64
	for {
		err := b.meter.engine.ChargeTokens(b.meter.manifest, input, output)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrInsufficientBalance) {
			return err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return errors.New("insufficient payment for output tokens")
		}
		ctx, cancel := context.WithTimeout(context.Background(), remaining)
		seen, err = b.meter.engine.WaitForCredit(ctx, b.meter.manifest, seen)
		cancel()
		if err != nil {
			return errors.New("insufficient payment for output tokens")
		}
	}
}

func eventUsage(event []byte) (json.RawMessage, bool) {
	lines := strings.Split(string(event), "\n")
	var data strings.Builder
	for _, line := range lines {
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		field, value, found := strings.Cut(line, ":")
		if !found || field != "data" {
			continue
		}
		if data.Len() > 0 {
			data.WriteByte('\n')
		}
		data.WriteString(strings.TrimPrefix(value, " "))
	}
	text := strings.TrimSpace(data.String())
	if text == "" || text == "[DONE]" {
		return nil, false
	}
	if !json.Valid([]byte(text)) {
		return nil, false
	}
	return json.RawMessage(text), true
}

func usageCounts(payload json.RawMessage) (int64, int64, bool, error) {
	var body struct {
		Usage *struct {
			PromptTokens     json.Number `json:"prompt_tokens"`
			CompletionTokens json.Number `json:"completion_tokens"`
		} `json:"usage"`
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&body); err != nil {
		return 0, 0, false, errors.New("completion chunk did not report token usage")
	}
	if body.Usage == nil {
		return 0, 0, false, nil
	}
	input, err := body.Usage.PromptTokens.Int64()
	if err != nil || input < 0 {
		return 0, 0, false, errors.New("completion reported a non-numeric token count")
	}
	output, err := body.Usage.CompletionTokens.Int64()
	if err != nil || output < 0 {
		return 0, 0, false, errors.New("completion reported a non-numeric token count")
	}
	return input, output, true, nil
}

func tokenMeterFrom(r *http.Request) *tokenMeter {
	meter, _ := r.Context().Value(tokenMeterKey{}).(*tokenMeter)
	return meter
}

// attachTokenResponse wraps a streamed completion so each chunk is paid first.
func attachTokenResponse(resp *http.Response) {
	if resp == nil || resp.Request == nil || resp.StatusCode != http.StatusOK {
		return
	}
	meter := tokenMeterFrom(resp.Request)
	if meter == nil || resp.Body == nil {
		return
	}
	if !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(strings.NewReader("data: {\"error\":{\"message\":\"completion did not stream token usage\"}}\n\n"))
		resp.Header.Set("Content-Type", "text/event-stream")
		resp.ContentLength = -1
		return
	}
	resp.Body = meter.wrap(resp.Body)
	resp.ContentLength = -1
}
