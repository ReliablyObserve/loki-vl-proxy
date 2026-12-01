package proxy

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

const (
	decodedTestBody = 2 << 20 // what the fake backend sends, decoded
	decodedTestHigh = 4 << 20 // -backend-max-decoded-response-bytes above the body
	decodedTestLow  = 1 << 20 // -backend-max-decoded-response-bytes below the body
)

// -backend-max-decoded-response-bytes: unset it is the 256 MiB that was fixed in the code; a value replaces it.
// conformance: operator-configurable-limits
func TestResolveExecutionLimits_DecodedBackendBodyBytes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured int
		want       int
	}{
		{"unset", 0, DefaultBackendMaxDecodedResponseBytes},
		{"raised", 1 << 30, 1 << 30},
		{"lowered", 1 << 20, 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveExecutionLimits(ExecutionLimitsConfig{BackendMaxDecodedResponseBytes: tc.configured}).DecodedBackendBodyBytes
			if got != tc.want {
				t.Fatalf("DecodedBackendBodyBytes = %d, want %d", got, tc.want)
			}
		})
	}
	if DefaultBackendMaxDecodedResponseBytes != 256<<20 {
		t.Fatalf("the default is %d, want the 256 MiB the proxy shipped with", DefaultBackendMaxDecodedResponseBytes)
	}
}

// The decoded limit is the larger of the two flags, so lowering the decoded one below the buffered one changes
// nothing, and raising either one raises the limit.
// conformance: operator-configurable-limits
func TestDecodedBodyLimit_IsTheLargerOfTheDecodedAndBufferedLimits(t *testing.T) {
	for _, tc := range []struct {
		name              string
		decoded, buffered int
		want              int64
	}{
		{"defaults", 0, 0, DefaultBackendMaxDecodedResponseBytes},
		{"decoded raised", 1 << 30, 0, 1 << 30},
		{"buffered raised above the decoded default", 0, 512 << 20, 512 << 20},
		{"decoded lowered below the buffered default", 1 << 20, 0, DefaultBackendMaxBufferedResponseBytes},
		{"both set, decoded larger", 8 << 20, 4 << 20, 8 << 20},
		{"both set, buffered larger", 4 << 20, 8 << 20, 8 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newGuardTestProxy(t, Config{BackendURL: "http://127.0.0.1:1", ExecutionLimits: ExecutionLimitsConfig{
				BackendMaxDecodedResponseBytes:  tc.decoded,
				BackendMaxBufferedResponseBytes: tc.buffered,
			}})
			if got := p.decodedBodyLimit(); got != tc.want {
				t.Fatalf("decodedBodyLimit = %d, want %d", got, tc.want)
			}
		})
	}
}

func decodedTestBackend(t *testing.T, encoding string, decoded int) *httptest.Server {
	t.Helper()
	frame := gzipBomb(t, decoded)
	if encoding == "zstd" {
		frame = zstdBomb(t, decoded)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", encoding)
		_, _ = w.Write(frame)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A gzip or zstd response that decodes past the limit fails with the size error; the same response under a higher
// -backend-max-decoded-response-bytes is read whole, on GET and POST, with the buffered limit left small.
// conformance: operator-configurable-limits
func TestVLRequests_DecodedLimitFollowsTheDecodedFlag(t *testing.T) {
	for _, encoding := range []string{"gzip", "zstd"} {
		srv := decodedTestBackend(t, encoding, decodedTestBody)
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			for _, tc := range []struct {
				name    string
				decoded int
				tooBig  bool
			}{
				{"below the body", decodedTestLow, true},
				{"above the body", decodedTestHigh, false},
			} {
				t.Run(encoding+" "+method+" "+tc.name, func(t *testing.T) {
					p := newBoundsProxy(t, Config{BackendURL: srv.URL, BackendCompression: encoding, ExecutionLimits: ExecutionLimitsConfig{
						BackendMaxDecodedResponseBytes: tc.decoded,
					}})
					if got, want := p.decodedBodyLimit(), int64(max(tc.decoded, boundsTestCap)); got != want {
						t.Fatalf("decodedBodyLimit = %d, want %d", got, want)
					}
					var resp *http.Response
					var err error
					if method == http.MethodGet {
						resp, err = p.vlGet(context.Background(), "/select/logsql/field_values", url.Values{"query": {"*"}, "field": {"x"}})
					} else {
						resp, err = p.vlPost(context.Background(), "/select/logsql/query", url.Values{"query": {"*"}})
					}
					if err != nil {
						t.Fatal(err)
					}
					defer resp.Body.Close()
					body, err := io.ReadAll(resp.Body)
					if tc.tooBig {
						requireTooLargeError(t, err)
						return
					}
					if err != nil || len(body) != decodedTestBody {
						t.Fatalf("read %d bytes, err %v; want the whole %d byte body", len(body), err, decodedTestBody)
					}
				})
			}
		}
	}
}

// The request coalescer reads a shared body up to the guard's BodyLimit when that is above its 256 MiB default, so a
// decoded limit above 256 MiB is not cut there: the guard reports the decoded limit, and never less than a label
// values cap.
// conformance: operator-configurable-limits
func TestBackendBodyGuard_BodyLimitCarriesTheDecodedLimit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		decoded int
		cap     int64
		want    int64
	}{
		{"default", 0, 0, DefaultBackendMaxDecodedResponseBytes},
		{"raised", 1 << 30, 0, 1 << 30},
		{"label values cap above the decoded limit", 0, 1 << 30, 1 << 30},
		{"label values cap below the decoded limit", 1 << 30, 64 << 20, 1 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newGuardTestProxy(t, Config{BackendURL: "http://127.0.0.1:1", ExecutionLimits: ExecutionLimitsConfig{BackendMaxDecodedResponseBytes: tc.decoded}})
			ctx := context.Background()
			if tc.cap > 0 {
				ctx = context.WithValue(ctx, metadataResponseCapKey{}, tc.cap)
			}
			guard := p.guardBackendBody(ctx, io.NopCloser(strings.NewReader("x")), "/select/logsql/field_values", url.Values{}, time.Now())
			bounded, ok := guard.(interface{ BodyLimit() int64 })
			if !ok {
				t.Fatalf("%T has no BodyLimit", guard)
			}
			if got := bounded.BodyLimit(); got != tc.want {
				t.Fatalf("BodyLimit = %d, want %d", got, tc.want)
			}
		})
	}
}

// A coalesced read of a response above the coalescer's 256 MiB default succeeds when the decoded limit is above it:
// before, the coalescer cut every shared body at 256 MiB whatever the flags said. A real 257 MiB body, so it skips
// under -short and the race detector.
// conformance: operator-configurable-limits
func TestVLRequests_CoalescedReadPassesTheCoalescerDefaultUnderAHigherDecodedLimit(t *testing.T) {
	if testing.Short() || raceDetectorEnabled {
		t.Skip("reads a 257 MiB body")
	}
	const body = 257 << 20
	srv := decodedTestBackend(t, "gzip", body)
	p := newBoundsProxy(t, Config{BackendURL: srv.URL, BackendCompression: "gzip", ExecutionLimits: ExecutionLimitsConfig{
		BackendMaxDecodedResponseBytes:  512 << 20,
		BackendMaxBufferedResponseBytes: 512 << 20,
	}})
	status, got, err := p.vlGetCoalescedWithStatus(context.Background(), "decoded-limit-test", "/select/logsql/field_values", url.Values{"query": {"*"}, "field": {"x"}})
	if err != nil || status != http.StatusOK || len(got) != body {
		t.Fatalf("status %d, %d bytes, err %v; want 200 and the whole %d byte body", status, len(got), err, body)
	}
}

// The log line of a decoded-size rejection names the flag that sets the limit: the decoded flag when it is the larger,
// the buffered one when that is.
// conformance: operator-configurable-limits
func TestBackendBodyGuard_DecodedRejectionNamesTheFlagThatSetsTheLimit(t *testing.T) {
	for _, tc := range []struct {
		name              string
		decoded, buffered int
		want              string
	}{
		{"decoded flag sets the limit", decodedTestLow, boundsTestCap, "limit_flag=-backend-max-decoded-response-bytes"},
		{"buffered flag sets the limit", boundsTestCap, decodedTestLow, "limit_flag=-backend-max-buffered-response-bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := decodedTestBackend(t, "gzip", decodedTestBody)
			p := newGuardTestProxy(t, Config{BackendURL: srv.URL, BackendCompression: "gzip", ExecutionLimits: ExecutionLimitsConfig{
				BackendMaxDecodedResponseBytes:  tc.decoded,
				BackendMaxBufferedResponseBytes: tc.buffered,
			}})
			var logs bytes.Buffer
			p.log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
			resp, err := p.vlGet(context.Background(), "/select/logsql/field_values", url.Values{"query": {"*"}, "field": {"x"}})
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if _, err := io.ReadAll(resp.Body); err == nil {
				t.Fatal("a body above the limit must fail")
			}
			if !strings.Contains(logs.String(), tc.want) {
				t.Fatalf("log %q does not contain %q", logs.String(), tc.want)
			}
		})
	}
}
