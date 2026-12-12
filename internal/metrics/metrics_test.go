package metrics

import (
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetrics_Handler_Output(t *testing.T) {
	m := NewMetrics()
	m.RecordRequest("labels", 200, 5*time.Millisecond)
	m.RecordRequest("query_range", 500, 100*time.Millisecond)
	m.RecordUpstreamCallsPerRequest("query_range", 3)
	m.RecordInternalOperation("translate_query", "cache_hit", 2*time.Millisecond)
	m.RecordCacheHit()
	m.RecordCacheMiss()
	m.RecordTranslation()
	m.RecordTranslationError()

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)

	body := w.Body.String()

	// Content-Type
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Errorf("expected text/plain content type, got %q", ct)
	}

	// Request counters
	if !strings.Contains(body, "loki_vl_proxy_requests_total") {
		t.Error("missing loki_vl_proxy_requests_total")
	}
	if !strings.Contains(body, `endpoint="labels"`) {
		t.Error("missing labels endpoint in metrics")
	}
	if !strings.Contains(body, `status="200"`) {
		t.Error("missing status=200 in metrics")
	}

	// Histogram
	if !strings.Contains(body, "loki_vl_proxy_request_duration_seconds_bucket") {
		t.Error("missing duration histogram buckets")
	}
	if !strings.Contains(body, "loki_vl_proxy_request_duration_seconds_sum") {
		t.Error("missing duration histogram sum")
	}
	if !strings.Contains(body, "loki_vl_proxy_request_duration_seconds_count") {
		t.Error("missing duration histogram count")
	}

	// Cache
	if !strings.Contains(body, "loki_vl_proxy_cache_hits_total 1") {
		t.Error("expected cache_hits_total 1")
	}
	if !strings.Contains(body, "loki_vl_proxy_cache_misses_total 1") {
		t.Error("expected cache_misses_total 1")
	}

	// Translations
	if !strings.Contains(body, "loki_vl_proxy_translations_total 1") {
		t.Error("expected translations_total 1")
	}
	if !strings.Contains(body, "loki_vl_proxy_translation_errors_total 1") {
		t.Error("expected translation_errors_total 1")
	}
	if !strings.Contains(body, "loki_vl_proxy_upstream_calls_per_request_bucket") {
		t.Error("missing upstream_calls_per_request histogram")
	}
	if !strings.Contains(body, `loki_vl_proxy_internal_operation_total{operation="translate_query",outcome="cache_hit"} 1`) {
		t.Error("expected translate_query internal operation counter")
	}

	// Uptime
	if !strings.Contains(body, "loki_vl_proxy_uptime_seconds") {
		t.Error("missing uptime metric")
	}
	if !strings.Contains(body, "loki_vl_proxy_active_requests 0") {
		t.Error("missing active requests gauge")
	}
	if !strings.Contains(body, `loki_vl_proxy_http_connections{state="active"} 0`) {
		t.Error("missing HTTP connection gauge")
	}
	if !strings.Contains(body, `loki_vl_proxy_http_connection_transitions_total{state="closed"} 0`) {
		t.Error("missing HTTP connection transition counter")
	}
	if !strings.Contains(body, `loki_vl_proxy_http_connection_rotations_total{reason="age"} 0`) {
		t.Error("missing HTTP connection rotation counter")
	}
	if !strings.Contains(body, "loki_vl_proxy_go_goroutines") {
		t.Error("missing prefixed go runtime metric")
	}
	if !strings.Contains(body, "loki_vl_proxy_process_resident_memory_bytes") {
		t.Error("missing prefixed process metric")
	}
}

func TestMetrics_Handler_EmptyState(t *testing.T) {
	m := NewMetrics()
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), "loki_vl_proxy_cache_hits_total 0") {
		t.Error("expected zero cache hits")
	}
	body := w.Body.String()
	for _, needle := range []string{
		`loki_vl_proxy_requests_total{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range",status="200"} 0`,
		`loki_vl_proxy_cache_hits_by_endpoint{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"} 0`,
		`loki_vl_proxy_backend_duration_seconds_count{system="vl",direction="upstream",endpoint="query_range",route="/loki/api/v1/query_range"} 0`,
		`loki_vl_proxy_upstream_calls_per_request_count{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"} 0`,
		`loki_vl_proxy_tenant_requests_total{system="loki",direction="downstream",tenant="__none__",endpoint="query_range",route="/loki/api/v1/query_range",status="200"} 0`,
		`loki_vl_proxy_client_requests_total{system="loki",direction="downstream",client="__none__",endpoint="query_range",route="/loki/api/v1/query_range"} 0`,
		`loki_vl_proxy_client_status_total{system="loki",direction="downstream",client="__none__",endpoint="query_range",route="/loki/api/v1/query_range",status="200"} 0`,
		`loki_vl_proxy_active_requests 0`,
		`loki_vl_proxy_http_connections{state="idle"} 0`,
		`loki_vl_proxy_http_connection_transitions_total{state="new"} 0`,
		`loki_vl_proxy_http_connection_rotations_total{reason="request_limit"} 0`,
		`loki_vl_proxy_circuit_breaker_state 0`,
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("expected pre-registered zero series %q", needle)
		}
	}
}

func TestMetrics_RecordTranslationError(t *testing.T) {
	m := NewMetrics()
	m.RecordTranslationError()
	m.RecordTranslationError()
	if m.translationErrors.Load() != 2 {
		t.Errorf("expected 2, got %d", m.translationErrors.Load())
	}
}

func TestMetrics_PatternSnapshotMetrics(t *testing.T) {
	m := NewMetrics()

	// Non-positive updates should be ignored/sanitized.
	m.RecordPatternsDetected(0)
	m.RecordPatternsDetected(-1)
	m.RecordPatternsStored(0)
	m.RecordPatternsStored(-2)
	m.RecordPatternsRestoredFromDisk(-1, -1)
	m.RecordPatternsRestoredFromPeers(-1, -1)
	m.RecordPatternsDeduplicated("mem", 0)
	m.RecordPatternsDeduplicated("disk", -1)
	m.SetPatternsInMemory(-1, -2, -3)
	m.SetPatternsLastResponse(-1, -2)
	m.SetPatternsPersistedDiskState(-1, -2, -3)
	m.SetPatternsPersistedDiskBytes(-10)
	m.RecordPatternsPersistWrite(-1)
	m.RecordPatternsRestoreBytes("disk", -1)
	m.RecordPatternsRestoreBytes("peer", -2)
	m.RecordPatternsQuality(0, -1, -2, 0, -1, -1, -1, -1, -1, false)
	m.RecordPatternsSnapshotMiss()

	// Positive updates should be recorded.
	m.RecordPatternsDetected(3)
	m.RecordPatternsStored(4)
	m.RecordPatternsRestoredFromDisk(2, 5)
	m.RecordPatternsRestoredFromPeers(7, 11)
	m.RecordPatternsDeduplicated("mem", 13)
	m.RecordPatternsDeduplicated("disk", 17)
	m.RecordPatternsDeduplicated("peer", 19)
	m.SetPatternsInMemory(13, 17, 19)
	m.SetPatternsLastResponse(5, 29)
	m.SetPatternsPersistedDiskState(31, 23, 37)
	m.RecordPatternsPersistWrite(41)
	m.RecordPatternsRestoreBytes("disk", 43)
	m.RecordPatternsRestoreBytes("peer", 47)
	m.RecordPatternsQuality(29, 23, 17, 11, 7, 3, 2, 13, 5, true)
	m.RecordPatternsSnapshotHit(false)
	m.RecordPatternsSnapshotHit(true)

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)
	body := w.Body.String()

	for _, needle := range []string{
		"loki_vl_proxy_patterns_detected_total 3",
		"loki_vl_proxy_patterns_stored_total 4",
		"loki_vl_proxy_patterns_restored_from_disk_total 2",
		"loki_vl_proxy_patterns_restored_disk_entries_total 5",
		"loki_vl_proxy_patterns_restored_from_peers_total 7",
		"loki_vl_proxy_patterns_restored_peer_entries_total 11",
		`loki_vl_proxy_patterns_deduplicated_total{source="mem"} 13`,
		`loki_vl_proxy_patterns_deduplicated_total{source="disk"} 17`,
		`loki_vl_proxy_patterns_deduplicated_total{source="peer"} 19`,
		"loki_vl_proxy_patterns_in_memory 13",
		"loki_vl_proxy_patterns_cache_keys 17",
		"loki_vl_proxy_patterns_in_memory_bytes 19",
		"loki_vl_proxy_patterns_last_response_patterns 5",
		"loki_vl_proxy_patterns_last_response_bytes 29",
		"loki_vl_proxy_patterns_persisted_disk_entries 23",
		"loki_vl_proxy_patterns_persisted_disk_patterns 31",
		"loki_vl_proxy_patterns_persisted_disk_bytes 37",
		"loki_vl_proxy_patterns_persist_writes_total 1",
		"loki_vl_proxy_patterns_persist_write_bytes_total 41",
		"loki_vl_proxy_patterns_restored_disk_bytes_total 43",
		"loki_vl_proxy_patterns_restored_peer_bytes_total 47",
		"loki_vl_proxy_patterns_source_lines_requested_total 29",
		"loki_vl_proxy_patterns_source_lines_scanned_total 23",
		"loki_vl_proxy_patterns_source_lines_observed_total 17",
		"loki_vl_proxy_patterns_windows_attempted_total 11",
		"loki_vl_proxy_patterns_windows_accepted_total 7",
		"loki_vl_proxy_patterns_windows_capped_total 3",
		"loki_vl_proxy_patterns_second_pass_windows_total 2",
		"loki_vl_proxy_patterns_mined_pre_merge_total 13",
		"loki_vl_proxy_patterns_mined_post_merge_total 5",
		"loki_vl_proxy_patterns_snapshot_hits_total 2",
		"loki_vl_proxy_patterns_snapshot_misses_total 1",
		"loki_vl_proxy_patterns_snapshot_reused_total 1",
		"loki_vl_proxy_patterns_low_coverage_responses_total 1",
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("expected metric %q in output", needle)
		}
	}
}

func TestResolveClientID_IgnoresUntrustedProxyHeadersByDefault(t *testing.T) {
	req := httptest.NewRequest("GET", "/metrics", nil)
	req.Header.Set("X-Grafana-User", "grafana-user")
	req.Header.Set("X-Forwarded-For", "203.0.113.10")
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("backend-user:secret")))
	req.RemoteAddr = "198.51.100.20:1234"

	got := ResolveClientID(req, false)
	if got != "198.51.100.20" {
		t.Fatalf("expected remote client identity when proxy headers are untrusted, got %q", got)
	}
}

func TestResolveClientID_UsesTrustedGrafanaUser(t *testing.T) {
	req := httptest.NewRequest("GET", "/metrics", nil)
	req.Header.Set("X-Grafana-User", "grafana-user")
	req.Header.Set("X-Scope-OrgID", "tenant-a")
	req.RemoteAddr = "198.51.100.20:1234"

	got := ResolveClientID(req, true)
	if got != "grafana-user" {
		t.Fatalf("expected trusted grafana user to win, got %q", got)
	}
}

func TestResolveClientID_UsesTrustedForwardedUserHeader(t *testing.T) {
	req := httptest.NewRequest("GET", "/metrics", nil)
	req.Header.Set("X-Forwarded-User", "idp-user@example.com")
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("backend-user:secret")))
	req.RemoteAddr = "198.51.100.20:1234"

	got := ResolveClientID(req, true)
	if got != "idp-user@example.com" {
		t.Fatalf("expected trusted forwarded user header to win, got %q", got)
	}
}

func TestMetrics_Handler_ExportsClientCentricBreakdowns(t *testing.T) {
	m := NewMetrics()
	m.RecordClientIdentity("grafana-user", "query_range", 20*time.Millisecond, 512)
	m.RecordClientStatus("grafana-user", "query_range", http.StatusTooManyRequests)
	m.RecordClientInflight("grafana-user", 1)
	m.RecordClientQueryLength("grafana-user", "query_range", len(`{app="api"}`))

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)

	body := w.Body.String()
	for _, metric := range []string{
		"loki_vl_proxy_client_status_total",
		"loki_vl_proxy_client_inflight_requests",
		"loki_vl_proxy_client_query_length_chars_bucket",
	} {
		if !strings.Contains(body, metric) {
			t.Fatalf("expected %s in metrics output", metric)
		}
	}
	if !strings.Contains(body, `client="grafana-user"`) {
		t.Fatal("expected client label in client-centric metrics")
	}
	if !strings.Contains(body, `status="429"`) {
		t.Fatal("expected per-client status metric for 429")
	}
}

func TestMetrics_Handler_ExportsConnectionVisibility(t *testing.T) {
	m := NewMetrics()
	m.RecordActiveRequest(2)
	m.RecordHTTPConnectionRotation("overload")
	connA, connB := net.Pipe()
	defer func() { _ = connA.Close() }()
	defer func() { _ = connB.Close() }()

	hook := m.ConnStateHook()
	hook(connA, http.StateNew)
	hook(connA, http.StateActive)
	hook(connA, http.StateIdle)
	hook(connA, http.StateClosed)

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)

	body := w.Body.String()
	for _, needle := range []string{
		`loki_vl_proxy_active_requests 2`,
		`loki_vl_proxy_http_connections{state="idle"} 0`,
		`loki_vl_proxy_http_connection_transitions_total{state="new"} 1`,
		`loki_vl_proxy_http_connection_transitions_total{state="active"} 1`,
		`loki_vl_proxy_http_connection_transitions_total{state="idle"} 1`,
		`loki_vl_proxy_http_connection_transitions_total{state="closed"} 1`,
		`loki_vl_proxy_http_connection_rotations_total{reason="overload"} 1`,
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("expected %q in metrics output\nbody:\n%s", needle, body)
		}
	}
}

func TestMetrics_Handler_BoundsTenantAndClientCardinality(t *testing.T) {
	m := NewMetricsWithLimits(1, 1)
	m.RecordTenantRequest("team-a", "query_range", 200, 10*time.Millisecond)
	m.RecordTenantRequest("team-b", "query_range", 200, 10*time.Millisecond)
	m.RecordClientIdentity("client-a", "query_range", 10*time.Millisecond, 10)
	m.RecordClientIdentity("client-b", "query_range", 10*time.Millisecond, 10)

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)

	body := w.Body.String()
	if !strings.Contains(body, `tenant="team-a"`) {
		t.Fatal("expected first tenant label to be retained")
	}
	if !strings.Contains(body, `tenant="__overflow__"`) {
		t.Fatal("expected overflow tenant bucket in metrics output")
	}
	if strings.Contains(body, `tenant="team-b"`) {
		t.Fatal("expected second tenant to be folded into overflow bucket")
	}
	if !strings.Contains(body, `client="client-a"`) {
		t.Fatal("expected first client label to be retained")
	}
	if !strings.Contains(body, `client="__overflow__"`) {
		t.Fatal("expected overflow client bucket in metrics output")
	}
	if strings.Contains(body, `client="client-b"`) {
		t.Fatal("expected second client to be folded into overflow bucket")
	}
}

func TestMetrics_Handler_CanDisableSensitiveLabels(t *testing.T) {
	m := NewMetricsWithOptions(2, 2, false)
	m.RecordTenantRequest("team-a", "query_range", 200, 10*time.Millisecond)
	m.RecordClientIdentity("grafana-user", "query_range", 10*time.Millisecond, 128)
	m.RecordClientStatus("grafana-user", "query_range", http.StatusOK)
	m.RecordClientInflight("grafana-user", 1)
	m.RecordClientQueryLength("grafana-user", "query_range", len(`{app="api"}`))
	m.RecordClientError("query_range", "timeout")

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)

	body := w.Body.String()
	for _, needle := range []string{
		"loki_vl_proxy_client_errors_total",
		`reason="timeout"`,
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("expected non-sensitive metric %q to remain exported", needle)
		}
	}
	for _, needle := range []string{
		"loki_vl_proxy_tenant_requests_total",
		"loki_vl_proxy_tenant_request_duration_seconds",
		"loki_vl_proxy_client_requests_total",
		"loki_vl_proxy_client_response_bytes_total",
		"loki_vl_proxy_client_status_total",
		"loki_vl_proxy_client_inflight_requests",
		"loki_vl_proxy_client_request_duration_seconds",
		"loki_vl_proxy_client_query_length_chars",
	} {
		if strings.Contains(body, needle) {
			t.Fatalf("did not expect sensitive metric %q when exports are disabled", needle)
		}
	}
}

func TestResolveClientContext_Branches(t *testing.T) {
	t.Run("trusted forwarded for", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/metrics", nil)
		req.Header.Set("X-Forwarded-For", "203.0.113.10, 198.51.100.20")
		req.RemoteAddr = "198.51.100.20:1234"

		clientID, source := ResolveClientContext(req, true)
		if clientID != "203.0.113.10" || source != "forwarded_for" {
			t.Fatalf("unexpected context: %q %q", clientID, source)
		}
	})

	t.Run("tenant preferred when proxy headers untrusted", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/metrics", nil)
		req.Header.Set("X-Scope-OrgID", "tenant-a")
		req.Header.Set("X-Forwarded-For", "203.0.113.10")
		req.RemoteAddr = "198.51.100.20:1234"

		clientID, source := ResolveClientContext(req, false)
		if clientID != "tenant-a" || source != "tenant" {
			t.Fatalf("unexpected context: %q %q", clientID, source)
		}
	})

	t.Run("remote addr fallback", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/metrics", nil)
		req.RemoteAddr = "198.51.100.20:1234"

		clientID, source := ResolveClientContext(req, false)
		if clientID != "198.51.100.20" || source != "remote_addr" {
			t.Fatalf("unexpected context: %q %q", clientID, source)
		}
	})

	t.Run("raw remote addr fallback", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/metrics", nil)
		req.RemoteAddr = "198.51.100.20"

		clientID, source := ResolveClientContext(req, false)
		if clientID != "198.51.100.20" || source != "remote_addr" {
			t.Fatalf("unexpected context: %q %q", clientID, source)
		}
	})
}

func TestResolveAuthContext_BasicAuthUser(t *testing.T) {
	req := httptest.NewRequest("GET", "/metrics", nil)
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("backend-user:secret")))

	authUser, authSource := ResolveAuthContext(req)
	if authUser != "backend-user" || authSource != "basic_auth" {
		t.Fatalf("unexpected auth context: %q %q", authUser, authSource)
	}
}

func TestResolveAuthContext_Empty(t *testing.T) {
	req := httptest.NewRequest("GET", "/metrics", nil)

	authUser, authSource := ResolveAuthContext(req)
	if authUser != "" || authSource != "" {
		t.Fatalf("expected empty auth context, got %q %q", authUser, authSource)
	}
}

func TestMetricKeyHelpers_NormalizeAndSplit(t *testing.T) {
	if got := normalizeMetricSystem("VL"); got != vlSystemLabel {
		t.Fatalf("normalizeMetricSystem(VL) = %q", got)
	}
	if got := normalizeMetricSystem("unknown"); got != lokiSystemLabel {
		t.Fatalf("normalizeMetricSystem(unknown) = %q", got)
	}
	if got := normalizeMetricRoute(" /custom/route ", ""); got != "/custom/route" {
		t.Fatalf("normalizeMetricRoute explicit route = %q", got)
	}
	if got := normalizeMetricRoute("", "labels"); got != "/loki/api/v1/labels" {
		t.Fatalf("normalizeMetricRoute seeded endpoint = %q", got)
	}
	if got := normalizeMetricRoute("", ""); got != "/unknown" {
		t.Fatalf("normalizeMetricRoute unknown = %q", got)
	}
	if got := normalizeMetricRoute("", "custom_endpoint"); got != "custom_endpoint" {
		t.Fatalf("normalizeMetricRoute endpoint fallback = %q", got)
	}
	if parts := splitMetricKey("one"+metricKeySep+"two", 3); parts != nil {
		t.Fatalf("expected nil split result for mismatched size, got %#v", parts)
	}
}

func TestMetrics_RecordRequest_FastPathAndFallbacks(t *testing.T) {
	m := NewMetrics()

	if !m.recordSeededRequest("query_range", http.StatusOK, 2*time.Millisecond) {
		t.Fatal("expected seeded request to use the fast path")
	}
	if m.recordSeededRequest("query_range", http.StatusTeapot, 2*time.Millisecond) {
		t.Fatal("unexpected seeded fast-path hit for non-pre-registered status")
	}
	if m.recordSeededRequest("custom", http.StatusOK, 2*time.Millisecond) {
		t.Fatal("unexpected seeded fast-path hit for unknown endpoint")
	}

	m.RecordRequest("query_range", http.StatusOK, 3*time.Millisecond)
	m.RecordRequest("adhoc", http.StatusAccepted, 6*time.Millisecond)
	m.RecordRequestWithRoute("query_range", "", http.StatusOK, 4*time.Millisecond)
	m.RecordRequestWithRoute("query_range", "/custom/query_range", http.StatusCreated, 5*time.Millisecond)

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)

	body := w.Body.String()
	for _, needle := range []string{
		`loki_vl_proxy_requests_total{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range",status="200"} 3`,
		`loki_vl_proxy_requests_total{system="loki",direction="downstream",endpoint="adhoc",route="adhoc",status="202"} 1`,
		`loki_vl_proxy_requests_total{system="loki",direction="downstream",endpoint="query_range",route="/custom/query_range",status="201"} 1`,
		`loki_vl_proxy_request_duration_seconds_count{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"} 3`,
		`loki_vl_proxy_request_duration_seconds_count{system="loki",direction="downstream",endpoint="adhoc",route="adhoc"} 1`,
		`loki_vl_proxy_request_duration_seconds_count{system="loki",direction="downstream",endpoint="query_range",route="/custom/query_range"} 1`,
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("expected metrics output to contain %q\nbody:\n%s", needle, body)
		}
	}
}

func TestMetrics_Handler_ExportsRouteAwareRequestAndBackendMetrics(t *testing.T) {
	m := NewMetrics()
	m.RecordRequestWithRoute("custom", "/custom/route", http.StatusTeapot, 3*time.Millisecond)
	m.RecordUpstreamRequest("VL", "select_logsql_query", "/select/logsql/query", http.StatusGatewayTimeout, 4*time.Millisecond)
	m.RecordEndpointCacheHitWithRoute("custom", "/custom/route")
	m.RecordEndpointCacheMissWithRoute("custom", "/custom/route")
	m.RecordBackendDurationWithRoute("select_logsql_query", "/select/logsql/query", 2*time.Millisecond)

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)

	body := w.Body.String()
	for _, needle := range []string{
		`loki_vl_proxy_requests_total{system="loki",direction="downstream",endpoint="custom",route="/custom/route",status="418"} 1`,
		`loki_vl_proxy_requests_total{system="vl",direction="upstream",endpoint="select_logsql_query",route="/select/logsql/query",status="504"} 1`,
		`loki_vl_proxy_cache_hits_by_endpoint{system="loki",direction="downstream",endpoint="custom",route="/custom/route"} 1`,
		`loki_vl_proxy_cache_misses_by_endpoint{system="loki",direction="downstream",endpoint="custom",route="/custom/route"} 1`,
		`loki_vl_proxy_backend_duration_seconds_count{system="vl",direction="upstream",endpoint="select_logsql_query",route="/select/logsql/query"} 1`,
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("expected route-aware metric %q", needle)
		}
	}
}

func TestSanitizeMetricIdentity(t *testing.T) {
	if got := sanitizeMetricIdentity("", "__fallback__"); got != "__fallback__" {
		t.Fatalf("expected fallback, got %q", got)
	}
	if got := sanitizeMetricIdentity("tenant:a", "__fallback__"); got != "tenant_a" {
		t.Fatalf("expected colon replacement, got %q", got)
	}
	long := strings.Repeat("a", 80)
	if got := sanitizeMetricIdentity(long, "__fallback__"); len(got) != 64 {
		t.Fatalf("expected truncation to 64 chars, got %d", len(got))
	}
}

func TestMetrics_RecordersAndHandler_ExposeAdditionalMetrics(t *testing.T) {
	m := NewMetricsWithLimits(0, 0)
	m.SetCircuitBreakerFunc(func() string { return "half-open" })
	m.RecordTenantRequest("team-a", "query_range", 200, 15*time.Millisecond)
	m.RecordClientError("query_range", "bad_query")
	m.RecordTupleMode("grafana_default_2tuple")
	m.RecordTupleMode("grafana_default_2tuple")
	m.RecordEndpointCacheHit("labels")
	m.RecordEndpointCacheMiss("labels")
	m.RecordBackendDuration("query_range", 25*time.Millisecond)
	m.RecordCoalesced()
	m.RecordCoalescedSaved()
	m.RecordQueryRangeWindowCacheHit()
	m.RecordQueryRangeWindowCacheMiss()
	m.RecordQueryRangeWindowFetchDuration(20 * time.Millisecond)
	m.RecordQueryRangeWindowMergeDuration(5 * time.Millisecond)
	m.RecordQueryRangeWindowCount(3)
	m.RecordQueryRangeWindowPrefilterAttempt()
	m.RecordQueryRangeWindowPrefilterError()
	m.RecordQueryRangeWindowPrefilterOutcome(2, 1)
	m.RecordQueryRangeWindowPrefilterDuration(3 * time.Millisecond)
	m.RecordQueryRangeAdaptiveState(4, 1400*time.Millisecond, 0.03)

	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler(w, r)
	body := w.Body.String()

	for _, snippet := range []string{
		`loki_vl_proxy_tenant_requests_total{system="loki",direction="downstream",tenant="team-a",endpoint="query_range",route="/loki/api/v1/query_range",status="200"} 1`,
		`loki_vl_proxy_client_errors_total{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range",reason="bad_query"} 1`,
		`loki_vl_proxy_cache_hits_by_endpoint{system="loki",direction="downstream",endpoint="labels",route="/loki/api/v1/labels"} 1`,
		`loki_vl_proxy_cache_misses_by_endpoint{system="loki",direction="downstream",endpoint="labels",route="/loki/api/v1/labels"} 1`,
		`loki_vl_proxy_backend_duration_seconds_count{system="vl",direction="upstream",endpoint="query_range",route="/loki/api/v1/query_range"} 1`,
		`loki_vl_proxy_coalesced_total 1`,
		`loki_vl_proxy_coalesced_saved_total 1`,
		`loki_vl_proxy_window_cache_hit_total 1`,
		`loki_vl_proxy_window_cache_miss_total 1`,
		`loki_vl_proxy_window_fetch_seconds_count 1`,
		`loki_vl_proxy_window_merge_seconds_count 1`,
		`loki_vl_proxy_window_count_count 1`,
		`loki_vl_proxy_window_prefilter_attempt_total 1`,
		`loki_vl_proxy_window_prefilter_error_total 1`,
		`loki_vl_proxy_window_prefilter_kept_total 2`,
		`loki_vl_proxy_window_prefilter_skipped_total 1`,
		`loki_vl_proxy_window_prefilter_duration_seconds_count 1`,
		`loki_vl_proxy_window_adaptive_parallel_current 4`,
		`loki_vl_proxy_window_adaptive_latency_ewma_seconds 1.4`,
		`loki_vl_proxy_window_adaptive_error_ewma 0.03`,
		`loki_vl_proxy_response_tuple_mode_total{mode="grafana_default_2tuple"} 2`,
		`loki_vl_proxy_circuit_breaker_state 2`,
	} {
		if !strings.Contains(body, snippet) {
			t.Fatalf("expected metrics output to contain %q\nbody:\n%s", snippet, body)
		}
	}
}

func TestMetrics_QueryRangeAdaptiveAndPrefilterClamps(t *testing.T) {
	m := NewMetrics()

	m.RecordQueryRangeWindowPrefilterOutcome(-1, 2)
	if got := m.windowPrefilterHitRatioPpm.Load(); got != 0 {
		t.Fatalf("expected clamped negative prefilter hit ratio to 0, got %d", got)
	}

	m.RecordQueryRangeWindowPrefilterOutcome(2, -1)
	if got := m.windowPrefilterHitRatioPpm.Load(); got != 1_000_000 {
		t.Fatalf("expected clamped oversized prefilter hit ratio to 1e6, got %d", got)
	}

	m.RecordQueryRangeAdaptiveState(-2, -5*time.Millisecond, -0.5)
	if got := m.windowAdaptiveParallelCurrent.Load(); got != 0 {
		t.Fatalf("expected negative adaptive parallelism to clamp to 0, got %d", got)
	}
	if got := m.windowAdaptiveLatencyEWMAms.Load(); got != 0 {
		t.Fatalf("expected negative adaptive latency to clamp to 0, got %d", got)
	}
	if got := m.windowAdaptiveErrorEWMAppm.Load(); got != 0 {
		t.Fatalf("expected negative adaptive error EWMA to clamp to 0, got %d", got)
	}

	m.RecordQueryRangeAdaptiveState(3, 1500*time.Millisecond, 1.5)
	if got := m.windowAdaptiveParallelCurrent.Load(); got != 3 {
		t.Fatalf("expected adaptive parallelism 3, got %d", got)
	}
	if got := m.windowAdaptiveLatencyEWMAms.Load(); got != 1500 {
		t.Fatalf("expected adaptive latency 1500ms, got %d", got)
	}
	if got := m.windowAdaptiveErrorEWMAppm.Load(); got != 1_000_000 {
		t.Fatalf("expected oversized adaptive error EWMA to clamp to 1e6, got %d", got)
	}
}

func TestNewMetricsWithLimits_Defaults(t *testing.T) {
	m := NewMetricsWithLimits(0, 0)
	if m.maxTenantLabels != defaultMaxTenantLabels {
		t.Fatalf("expected default tenant limit, got %d", m.maxTenantLabels)
	}
	if m.maxClientLabels != defaultMaxClientLabels {
		t.Fatalf("expected default client limit, got %d", m.maxClientLabels)
	}
}

// Upstream calls that ended 5xx are counted by origin, client or background, in the scrape and in OTLP; any other
// status is not counted.
func TestMetrics_UpstreamFailuresByOrigin(t *testing.T) {
	m := NewMetrics()
	m.RecordUpstreamFailureOrigin("vl", "select_logsql_stream_field_names", 504, "background")
	m.RecordUpstreamFailureOrigin("vl", "select_logsql_stream_field_names", 504, "background")
	m.RecordUpstreamFailureOrigin("vl", "select_logsql_stream_field_names", 504, "client")
	m.RecordUpstreamFailureOrigin("vl", "select_logsql_stream_field_names", 499, "client")
	m.RecordUpstreamFailureOrigin("vl", "select_logsql_query", 200, "client")
	w := httptest.NewRecorder()
	m.Handler(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := w.Body.String()
	for _, want := range []string{
		`loki_vl_proxy_upstream_failures_by_origin_total{system="vl",endpoint="select_logsql_stream_field_names",status="504",origin="background"} 2`,
		`loki_vl_proxy_upstream_failures_by_origin_total{system="vl",endpoint="select_logsql_stream_field_names",status="504",origin="client"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %s", want)
		}
	}
	if strings.Contains(body, `status="499",origin=`) || strings.Contains(body, `endpoint="select_logsql_query",status="200"`) {
		t.Error("a call that did not end 5xx was counted")
	}
	payload, err := json.Marshal(NewOTLPPusher(OTLPConfig{Endpoint: "http://unused"}, m).buildPayload())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(payload), `"loki_vl_proxy_upstream_failures_by_origin_total"`) || !strings.Contains(string(payload), `"proxy.origin"`) {
		t.Error("the OTLP payload lacks loki_vl_proxy_upstream_failures_by_origin_total by proxy.origin")
	}
}
