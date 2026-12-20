package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// conformance: semantics/label-browser-cold-first-listing
func TestServiceEmptyProof(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		off    bool
		empty  bool
	}{
		{"empty", 200, "", false, true},
		{"row", 200, `{"_time":"2026-01-01T12:00:00Z"}`, false, false},
		{"partial", 206, "", false, false},
		{"malformed", 200, "{}", false, false},
		{"error", 500, "", false, false},
		{"disabled", 200, "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes, streams atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/select/logsql/field_values":
					writeProofValues(w, nil)
				case "/select/logsql/query":
					probes.Add(1)
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
				case "/select/logsql/streams":
					streams.Add(1)
					writeProofValues(w, []string{`{app="example",service_name="svc"}`})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			p.streamLabelProofOff = tc.off
			params := proofParams("*")
			got, err := p.serviceNameValues(context.Background(), `{app="example"}`, params.Get("start"), params.Get("end"))
			if err != nil || (probes.Load() == 0) != tc.off || (streams.Load() == 0) != tc.empty || (tc.empty && len(got) != 0) || (!tc.empty && (len(got) != 1 || got[0] != "svc")) {
				t.Fatalf("got %v, error %v, probes %d, streams %d", got, err, probes.Load(), streams.Load())
			}
		})
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestServiceValueGroups(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		fallback   bool
	}{
		{"complete", `{"service_name":"svc","n":"4096"}`, false},
		{"row limit", `{"service_name":"partial","n":"4097"}`, true},
		{"invalid count", `{"service_name":"partial","n":"-1"}`, true},
		{"missing service", `{"n":"3"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes, fields atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/select/logsql/query":
					probes.Add(1)
					_, _ = w.Write([]byte(tc.body))
				case "/select/logsql/field_values":
					fields.Add(1)
					writeProofValues(w, []string{"svc"})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			p.metadataScanLimiter = newMetadataScanLimiter(8, 1, 0, 0.3, 1.5, nil)
			params := proofParams("*")
			got, err := p.serviceNameValuesFromNativeFields(context.Background(), `{app="example"}`, params.Get("start"), params.Get("end"))
			if err != nil || probes.Load() != 1 || (fields.Load() > 0) != tc.fallback || len(got) != 1 || got[0] != "svc" {
				t.Fatalf("got %v err %v probes %d fields %d", got, err, probes.Load(), fields.Load())
			}
		})
	}
}
