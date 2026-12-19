package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// TraceConfig enables independent OTLP/HTTP JSON export. Endpoint is the full traces URL.
type TraceConfig struct {
	Endpoint    string
	ServiceName string
	Rate        int
}

func (cfg TraceConfig) Validate() error {
	if cfg.Rate < 0 || cfg.Rate > traceRateMax {
		return errors.New("-otlp-traces-rate must be between 0 and 1000")
	}
	if cfg.Endpoint == "" {
		return nil
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.Path == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.New("-otlp-traces-endpoint requires a full HTTP(S) URL with a path and no credentials, query or fragment")
	}
	return nil
}

const (
	traceRateMax     = 1000
	traceBatchSize   = 16
	traceQueueSize   = 128
	traceClientLimit = 32
	traceTimeout     = 2 * time.Second
)

// The collector never runs in the request goroutine. Each queue slot holds one
// complete request, so overload cannot separate a parent from its children.
type traceExporter struct {
	cfg      TraceConfig
	log      *slog.Logger
	mu       sync.Mutex
	epoch    time.Time
	admitted int
	stopped  bool
	queue    chan []traceSpan
	done     chan struct{}
	cancel   context.CancelFunc
	lost     atomic.Uint64
}

func newTraceExporter(cfg TraceConfig, log *slog.Logger) *traceExporter {
	if cfg.Endpoint == "" {
		return nil
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = "loki-vl-proxy"
	}
	e := &traceExporter{cfg: cfg, log: log}
	if cfg.Rate > 0 {
		e.queue = make(chan []traceSpan, traceQueueSize)
		e.done = make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		e.cancel = cancel
		go e.run(ctx)
	}
	return e
}

func (e *traceExporter) admit(now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if now.Sub(e.epoch) >= time.Second {
		e.epoch = now
		e.admitted = 0
	}
	if e.stopped || e.admitted >= e.cfg.Rate {
		return false
	}
	e.admitted++
	return true
}

func (e *traceExporter) submit(spans []traceSpan) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopped {
		return
	}
	select {
	case e.queue <- spans:
	default:
		e.lost.Add(1)
	}
}

func (e *traceExporter) shutdown(ctx context.Context) {
	if e == nil || e.queue == nil {
		return
	}
	e.mu.Lock()
	if !e.stopped {
		e.stopped = true
		close(e.queue)
	}
	e.mu.Unlock()
	defer e.cancel()
	timer := time.NewTimer(traceTimeout)
	defer timer.Stop()
	select {
	case <-e.done:
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (e *traceExporter) run(ctx context.Context) {
	defer close(e.done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	client := &http.Client{Timeout: traceTimeout, Transport: &http.Transport{MaxResponseHeaderBytes: 64 << 10, MaxIdleConnsPerHost: 1, IdleConnTimeout: 30 * time.Second}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	var batch []traceSpan
	var requests int
	flush := func() {
		if requests > 0 && !e.send(ctx, client, batch) {
			e.lost.Add(uint64(requests))
		}
		batch = nil
		requests = 0
	}
	report := func() {
		if n := e.lost.Swap(0); n != 0 {
			e.log.Warn("trace_export_incomplete", "requests", n)
		}
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			flush()
			report()
		case spans, ok := <-e.queue:
			if !ok {
				flush()
				report()
				return
			}
			batch = append(batch, spans...)
			requests++
			if requests == traceBatchSize {
				flush()
			}
		}
	}
}

// OTLP JSON uses hex IDs, numeric enum values and decimal strings for int64.
type traceValue struct {
	Text    string `json:"stringValue,omitempty"`
	Integer string `json:"intValue,omitempty"`
}

type traceAttribute struct {
	Key   string     `json:"key"`
	Value traceValue `json:"value"`
}

func traceString(k, v string) traceAttribute {
	return traceAttribute{k, traceValue{Text: v}}
}
func traceInt(k string, v int64) traceAttribute {
	return traceAttribute{k, traceValue{Integer: strconv.FormatInt(v, 10)}}
}

type traceSpan struct {
	TraceID    string           `json:"traceId"`
	SpanID     string           `json:"spanId"`
	ParentID   string           `json:"parentSpanId,omitempty"`
	Name       string           `json:"name"`
	Kind       int              `json:"kind"`
	Flags      uint32           `json:"flags"`
	Start      int64            `json:"startTimeUnixNano,string"`
	End        int64            `json:"endTimeUnixNano,string"`
	Attributes []traceAttribute `json:"attributes"`
	Status     map[string]int   `json:"status,omitempty"`
}

func (e *traceExporter) send(ctx context.Context, c *http.Client, spans []traceSpan) bool {
	data, err := json.Marshal(map[string]any{"resourceSpans": []any{map[string]any{
		"resource":   map[string]any{"attributes": []traceAttribute{traceString("service.name", e.cfg.ServiceName)}},
		"scopeSpans": []any{map[string]any{"scope": map[string]string{"name": "loki-vl-proxy"}, "spans": spans}},
	}}})
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.cfg.Endpoint, bytes.NewReader(data))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return false
	}
	// VictoriaTraces can acknowledge an accepted batch with an empty 200.
	// Read to a clean EOF before accepting it or a JSON acknowledgement:
	// a broken transfer can end before any bytes or after a complete object.
	body := &io.LimitedReader{R: res.Body, N: (64 << 10) + 1}
	payload, err := io.ReadAll(body)
	if err != nil || body.N == 0 {
		return false
	}
	if len(payload) == 0 {
		return true
	}
	var response *struct {
		Partial struct {
			Rejected json.RawMessage `json:"rejectedSpans"`
		} `json:"partialSuccess"`
	}
	if json.Unmarshal(payload, &response) != nil || response == nil {
		return false
	}
	n := string(response.Partial.Rejected)
	return n == "" || n == "0" || n == `"0"`
}
