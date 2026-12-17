package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// listedUnwrapFakeVL answers in process the raw row reads of the listed logfmt route with an hour of logfmt lines of a payment
// service (one every 150ms over 720 streams, an amount in every line), the rows of a read filtered on a stored
// field it does not hold with none, the projection's rows for a projected read (every field a stream field), and every
// other endpoint with no data.
func listedUnwrapFakeVL(s0 time.Time, rows int) benchRoundTrip {
	var body, projected, streams bytes.Buffer
	for i := 0; i < rows; i++ {
		ts := s0.Add(time.Duration(i) * 150 * time.Millisecond)
		pod := fmt.Sprintf("payment-%04d", i%720)
		stream := `{app="payment-service",env="production",level="info",namespace="prod",pod="` + pod + `"}`
		line := fmt.Sprintf(`level=info msg="payment processed" tx_id=tx_%08x amount=%d.%02d currency=USD provider=stripe latency_ms=%d user_id=user_%d`, i*7919, i%9999, i%100, i%8000, i%500)
		fmt.Fprintf(&body, `{"_msg":%q,"_stream":%q,"_stream_id":"0000%020d","_time":%q,"app":"payment-service","env":"production","level":"info","namespace":"prod","pod":%q}`+"\n",
			line, stream, i%720, ts.UTC().Format(time.RFC3339Nano), pod)
		// The projection's row (listedProjectionPipes): the listed key's value, the stream ID, no line, no stream field;
		// the stream listing (listedProjectionStreams) names each stream once with its rows.
		fmt.Fprintf(&projected, `{"__lvp_u_amount":"%d.%02d","_stream_id":"0000%020d","_time":%q,"level":"info"}`+"\n", i%9999, i%100, i%720, ts.UTC().Format(time.RFC3339Nano))
		if i < 720 {
			fmt.Fprintf(&streams, `{"_stream_id":"0000%020d","_stream":%q,"%s":"%d"}`+"\n", i, stream, listedStreamRowsField, (rows-i+719)/720)
		}
	}
	payload := body.Bytes()
	listing := []byte(`{"values":[{"value":"app","hits":` + strconv.Itoa(rows) + `},{"value":"env","hits":` + strconv.Itoa(rows) +
		`},{"value":"level","hits":` + strconv.Itoa(rows) + `},{"value":"namespace","hits":` + strconv.Itoa(rows) + `},{"value":"pod","hits":` + strconv.Itoa(rows) + `}]}`)
	return benchRoundTrip(func(r *http.Request) (*http.Response, error) {
		_ = r.ParseForm()
		answer, ctype := []byte(`{}`), "application/json"
		if r.URL.Path == "/select/logsql/query" {
			answer, ctype = nil, "application/stream+json"
			switch q := r.Form.Get("query"); {
			case strings.Contains(q, "| stats by (_stream_id, _stream) count()"):
				answer = streams.Bytes()
			case strings.Contains(q, "unpack_logfmt fields"):
				answer = projected.Bytes()
			case !strings.Contains(q, `amount:!""`):
				answer = payload
			}
		}
		if r.URL.Path == "/select/logsql/field_names" || r.URL.Path == "/select/logsql/stream_field_names" {
			answer = listing
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {ctype}}, Body: io.NopCloser(bytes.NewReader(answer)),
			Request: r, ProtoMajor: 1, ProtoMinor: 1}, nil
	})
}

// BenchmarkListedLogfmtUnwrapRange measures the range answers of the listed logfmt route over an hour of lines read
// from the fake backend: an alias (every row read and evaluated) and a list that omits the unwrapped label (the read
// filtered on the stored label, no row), cold (no cache) at a 5s step.
func BenchmarkListedLogfmtUnwrapRange(b *testing.B) {
	s0 := time.Unix(1700000400, 0).UTC()
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.NewDisabled(), LogLevel: "error"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.client.Transport = listedUnwrapFakeVL(s0, 24000)
	p.storeBackendVersion("v1.50.0", "v1.50.0")
	for _, tc := range []struct{ name, query string }{
		{"alias", `avg_over_time({app="payment-service"} | logfmt a="amount" | unwrap a [5m])`},
		{"omitted", `max_over_time({app="payment-service"} | logfmt msg | unwrap amount [5m])`},
	} {
		params := url.Values{
			"query": {tc.query},
			"start": {strconv.FormatInt(s0.Add(5*time.Minute).Unix(), 10)},
			"end":   {strconv.FormatInt(s0.Add(time.Hour).Unix(), 10)},
			"step":  {"5"},
		}
		target := "/loki/api/v1/query_range?" + params.Encode()
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rec := httptest.NewRecorder()
				p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, target, nil))
				if rec.Code != http.StatusOK {
					b.Fatalf("status %d: %s", rec.Code, rec.Body)
				}
			}
		})
	}
}
