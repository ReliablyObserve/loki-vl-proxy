//go:build e2e

package e2e_compat

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/casefixtures"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/metricparity"
)

func TestQuerySemanticsMatrixTenantScopedRequestCarriesOrgID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-Scope-OrgID"); got != "4200000000" {
			t.Errorf("X-Scope-OrgID = %q, want %q", got, "4200000000")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	req, err := http.NewRequest(http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range tenantRequestHeaders("4200000000") {
		req.Header.Set(key, value)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusNoContent)
	}
}

func TestQuerySemanticsMatrixTenantScopedVLRequestUsesAccountAndProjectHeaders(t *testing.T) {
	headers := victoriaLogsTenantHeaders("4200000000")
	if got := headers["AccountID"]; got != "4200000000" {
		t.Errorf("AccountID = %q, want %q", got, "4200000000")
	}
	if got := headers["ProjectID"]; got != "0" {
		t.Errorf("ProjectID = %q, want %q", got, "0")
	}
	if _, ok := headers["X-Scope-OrgID"]; ok {
		t.Error("VictoriaLogs request must not use Loki's X-Scope-OrgID header")
	}
}

func TestQuerySemanticsMatrixScopeQueryAddsFixtureMarker(t *testing.T) {
	for _, tc := range []struct {
		name, query, want string
	}{
		{"existing_matchers", `{app="api-gateway"} | json`, `{app="api-gateway",query_semantics_run_id="run-123"} | json`},
		{"empty_selector", `{} |= "timeout"`, `{query_semantics_run_id="run-123"} |= "timeout"`},
		{"brace_in_matcher_value", `{message="literal } brace"}`, `{message="literal } brace",query_semantics_run_id="run-123"}`},
		{"all_selectors", `{app="api-gateway"} / on(app) {level="error"}`, `{app="api-gateway",query_semantics_run_id="run-123"} / on(app) {level="error",query_semantics_run_id="run-123"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := scopeQuerySemanticsQuery(tc.query, "run-123")
			if err != nil {
				t.Fatalf("scope query: %v", err)
			}
			if got != tc.want {
				t.Fatalf("scoped query = %q, want %q", got, tc.want)
			}
		})
	}
	if _, err := scopeQuerySemanticsQuery(`rate(foo[5m])`, "run-123"); err == nil {
		t.Fatal("query without a stream selector was accepted")
	}
}

type querySemanticsMatrix struct {
	Description      string                          `json:"description"`
	Oracle           string                          `json:"oracle"`
	Cases            []querySemanticsCase            `json:"cases"`
	PerformanceCases []querySemanticsPerformanceCase `json:"performance_cases"`
}

type querySemanticsPerformanceCase struct {
	ID       string `json:"id"`
	Category string `json:"category"`
	CaseID   string `json:"case_id,omitempty"`
	Query    string `json:"query,omitempty"`
}

type querySemanticsOperations struct {
	Description string                    `json:"description"`
	Operations  []querySemanticsOperation `json:"operations"`
	DepthPaths  []querySemanticsDepthPath `json:"depth_paths"`
}

type querySemanticsOperation struct {
	Name     string   `json:"name"`
	Category string   `json:"category"`
	Cases    []string `json:"cases"`
}

type querySemanticsDepthPath struct {
	ID               string   `json:"id"`
	Depth            int      `json:"depth"`
	Parser           string   `json:"parser"`
	Stages           []string `json:"stages"`
	MatrixCases      []string `json:"matrix_cases"`
	RegistryItems    []string `json:"registry_items"`
	RegistryCases    []string `json:"registry_cases"`
	LiveTest         string   `json:"live_test"`
	RecordedEvidence string   `json:"recorded_evidence"`
	RelatedTests     []string `json:"related_tests,omitempty"`
}

type querySemanticsCase struct {
	EntryLimit          int    `json:"entry_limit,omitempty"`
	Direction           string `json:"direction,omitempty"`
	ID                  string `json:"id"`
	Family              string `json:"family"`
	Endpoint            string `json:"endpoint"`
	Query               string `json:"query"`
	Step                string `json:"step"`
	Window              string `json:"window,omitempty"`
	evaluationGrid      time.Duration
	Expectation         string            `json:"expectation"`
	ExpectResultType    string            `json:"expect_result_type"`
	Compare             string            `json:"compare"`
	RequireNonEmpty     bool              `json:"require_non_empty"`
	KnownDeviation      string            `json:"known_deviation,omitempty"`
	LineLimit           int               `json:"line_limit,omitempty"`
	ExpectedFields      []string          `json:"expected_fields,omitempty"`
	ExpectedErrorLabels map[string]string `json:"expected_error_labels,omitempty"`
	RequireEmptyGroup   bool              `json:"require_empty_group,omitempty"`
	SourceControl       string            `json:"source_control,omitempty"`
	RequireEmptyResult  bool              `json:"require_empty_result,omitempty"`
	// ExpectProxyOperation names an operation/outcome of loki_vl_proxy_internal_operation_total the proxy must count
	// while answering the case: the route the case exists to prove (parsed_value_restriction/restricted is the
	// restricted raw read, not the stats pushdown).
	ExpectProxyOperation string `json:"expect_proxy_operation,omitempty"`
	// Proxy names the proxy variant that answers the case: "" is the parity proxy, "line_keys" the proxy with
	// -json-line-fields-as-line-keys on (loki-vl-proxy-line-keys in docker-compose.yml), or "cold", the in-process
	// proxy whose hot and cold URLs both point to the stack's VictoriaLogs, with these fixtures routed cold-only.
	Proxy string `json:"proxy,omitempty"`
	// MinLokiVersion is the first Loki minor release ("3.7") whose answer the case holds: the proxy answers as the
	// pinned Loki does, and an older release that answers it differently is no reference for it.
	MinLokiVersion string `json:"min_loki_version,omitempty"`
	MinLokiReason  string `json:"min_loki_reason,omitempty"` // what that version changed
}

// lineKeysProxyURL is the proxy variant with -json-line-fields-as-line-keys on.
var lineKeysProxyURL = envOr("PROXY_LINE_KEYS_URL", "http://localhost:13112")

// querySemanticsProxy is the base URL of the proxy that answers tc.
func querySemanticsProxy(t *testing.T, tc querySemanticsCase, coldURL string) string {
	t.Helper()
	switch tc.Proxy {
	case "":
		return proxyURL
	case "line_keys":
		return lineKeysProxyURL
	case "cold":
		if coldURL == "" {
			t.Fatalf("case %s needs the in-process cold proxy", tc.ID)
		}
		return coldURL
	}
	t.Fatalf("case %s names an unknown proxy variant %q", tc.ID, tc.Proxy)
	return ""
}

func querySemanticsOneSource(body string) error {
	var reply struct {
		Status   string   `json:"status"`
		Warnings []string `json:"warnings"`
		Data     struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &reply); err != nil {
		return err
	}
	if reply.Status != "success" || len(reply.Warnings) != 0 || reply.Data.ResultType != "vector" || len(reply.Data.Result) != 1 || reply.Data.Result[0].Metric == nil || len(reply.Data.Result[0].Metric) != 0 || len(reply.Data.Result[0].Value) != 2 || string(reply.Data.Result[0].Value[1]) != `"1"` {
		return fmt.Errorf("source control must return exactly one ungrouped row without warnings: %s", body)
	}
	return nil
}

func querySemanticsEmptyMetric(body, resultType string) error {
	var reply struct {
		Status   string   `json:"status"`
		Warnings []string `json:"warnings"`
		Data     struct {
			ResultType string            `json:"resultType"`
			Result     []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &reply); err != nil {
		return err
	}
	if reply.Status != "success" || len(reply.Warnings) != 0 || reply.Data.ResultType != resultType || reply.Data.Result == nil || len(reply.Data.Result) != 0 {
		return fmt.Errorf("expected recorded empty %s without warnings: %s", resultType, body)
	}
	return nil
}

// querySemanticsLogEntries compares the full stream identity and every log
// value, including optional structured metadata. It treats stream and entry
// ordering as immaterial but retains duplicate entries as distinct counts.
func querySemanticsLogEntries(body string) (map[string]int, error) {
	var response struct {
		Data struct {
			Result *[]struct {
				Stream map[string]string   `json:"stream"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &response); err != nil {
		return nil, err
	}
	if response.Data.Result == nil {
		return nil, fmt.Errorf("missing log result")
	}
	entries := make(map[string]int)
	for _, series := range *response.Data.Result {
		if series.Stream == nil || series.Values == nil {
			return nil, fmt.Errorf("log series lacks stream or values")
		}
		for _, value := range series.Values {
			if len(value) < 2 || len(value) > 3 {
				return nil, fmt.Errorf("log value must contain timestamp, line and optional metadata")
			}
			var entry struct {
				Stream    map[string]string  `json:"stream"`
				Timestamp string             `json:"timestamp"`
				Line      string             `json:"line"`
				Metadata  *map[string]string `json:"metadata,omitempty"`
			}
			entry.Stream = series.Stream
			if err := json.Unmarshal(value[0], &entry.Timestamp); err != nil {
				return nil, fmt.Errorf("log timestamp: %w", err)
			}
			if err := json.Unmarshal(value[1], &entry.Line); err != nil {
				return nil, fmt.Errorf("log line: %w", err)
			}
			if len(value) == 3 {
				entry.Metadata = new(map[string]string)
				if err := json.Unmarshal(value[2], entry.Metadata); err != nil || *entry.Metadata == nil {
					return nil, fmt.Errorf("invalid log metadata: %v", err)
				}
			}
			key, err := json.Marshal(entry)
			if err != nil {
				return nil, err
			}
			entries[string(key)]++
		}
	}
	return entries, nil
}

func querySemanticsSameLogEntries(left, right map[string]int) bool {
	if len(left) != len(right) {
		return false
	}
	for entry, count := range left {
		if right[entry] != count {
			return false
		}
	}
	return true
}

func loadQuerySemanticsMatrix(t testing.TB) querySemanticsMatrix {
	t.Helper()

	data, err := os.ReadFile("query-semantics-matrix.json")
	if err != nil {
		t.Fatalf("read query semantics matrix: %v", err)
	}
	var matrix querySemanticsMatrix
	if err := json.Unmarshal(data, &matrix); err != nil {
		t.Fatalf("decode query semantics matrix: %v", err)
	}
	if err := validateQuerySemanticsMatrix(matrix); err != nil {
		t.Fatal(err)
	}
	if err := alignQuerySemanticsUnwrapControls(&matrix); err != nil {
		t.Fatal(err)
	}
	return matrix
}

const unwrapSingleInvalidLinePrefix = "unwrap_single_invalid_line_"

// Keep the recorded api-gateway selector. The invalid _TIME stream must
// not contribute an extra row to the regular api-gateway fixture.
func (tc querySemanticsCase) fixtureRunID(tenant string) string {
	if strings.HasPrefix(tc.ID, "json_stored_label_") {
		return tenant + "-" + tc.ID
	}
	if strings.HasPrefix(tc.ID, "logfmt_level_count_") {
		return tenant + "-level-count"
	}
	if strings.HasPrefix(tc.ID, "metric_sample_precision_") {
		return tenant + "-precision"
	}
	if strings.HasPrefix(tc.ID, "unwrap_alike_keys_") {
		return tenant + "-alike"
	}
	if strings.HasPrefix(tc.ID, unwrapSingleInvalidLinePrefix+"reserved_") {
		return tenant + "-reserved"
	}
	return tenant
}

// The linked instant and range controls read the same row at the same end. Derive their shared grid from their
// largest declared step, as the original differential does. Each control family keeps its own grid.
func alignQuerySemanticsUnwrapControls(matrix *querySemanticsMatrix) error {
	for _, prefix := range []string{unwrapSingleInvalidLinePrefix, rootSumMatrixPrefix} {
		var grid time.Duration
		for _, tc := range matrix.Cases {
			if !strings.HasPrefix(tc.ID, prefix) || tc.Step == "" {
				continue
			}
			step, err := time.ParseDuration(tc.Step + "s")
			if err != nil || step <= 0 {
				return fmt.Errorf("invalid unwrap-control step %q", tc.Step)
			}
			if step > grid {
				grid = step
			}
		}
		for i := range matrix.Cases {
			if strings.HasPrefix(matrix.Cases[i].ID, prefix) {
				if grid == 0 {
					return fmt.Errorf("unwrap controls have no range step")
				}
				matrix.Cases[i].evaluationGrid = grid
			}
		}
	}
	return nil
}

func querySemanticsCaseQuery(t testing.TB, id string) string {
	t.Helper()
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if tc.ID == id {
			return tc.Query
		}
	}
	t.Fatalf("unknown query semantics case %q", id)
	return ""
}

var matrixLabelEndpoint = regexp.MustCompile(`^(labels|label/[a-zA-Z_][a-zA-Z0-9_]*/values)$`)

func validateQuerySemanticsMatrix(matrix querySemanticsMatrix) error {
	if len(matrix.Cases) == 0 {
		return fmt.Errorf("query semantics matrix must not be empty")
	}
	seen := make(map[string]bool, len(matrix.Cases))
	qualityQueries := make(map[string]string, len(matrix.Cases))
	qualitySuccess := make(map[string]bool, len(matrix.Cases))
	qualityCases := make(map[string]querySemanticsCase, len(matrix.Cases))
	for _, tc := range matrix.Cases {
		if seen[tc.ID] {
			return fmt.Errorf("duplicate query semantics case %q", tc.ID)
		}
		seen[tc.ID] = true
		qualityQueries[tc.Query] = tc.ID
		qualitySuccess[tc.ID] = tc.Expectation == "success"
		qualityCases[tc.ID] = tc
		if tc.ID == "" || tc.Endpoint == "" || tc.Query == "" || tc.Expectation == "" {
			return fmt.Errorf("query semantics case must define id, endpoint, query, and expectation: %+v", tc)
		}
		if tc.EntryLimit != 0 || tc.Direction != "" {
			if tc.Endpoint != "query_range" || tc.Compare != "log_entries" || tc.EntryLimit <= 0 || (tc.Direction != "forward" && tc.Direction != "backward") {
				return fmt.Errorf("invalid log limit or direction for %q", tc.ID)
			}
		}
		labelList := matrixLabelEndpoint.MatchString(tc.Endpoint)
		switch tc.Endpoint {
		case "query", "query_range", "detected_fields", "patterns":
		default:
			if !labelList {
				return fmt.Errorf("unsupported query semantics endpoint %q in case %q", tc.Endpoint, tc.ID)
			}
			if tc.Compare != "empty_label_list" || tc.Expectation != "success" || tc.RequireNonEmpty {
				return fmt.Errorf("label case %q must compare the empty success envelope", tc.ID)
			}
		}
		switch tc.Proxy {
		case "", "line_keys", "cold":
		default:
			return fmt.Errorf("unknown proxy variant %q in case %q", tc.Proxy, tc.ID)
		}
		if tc.Proxy == "cold" && (tc.Endpoint != "query_range" || tc.Expectation != "success" || tc.Compare != "log_entries" || !tc.RequireNonEmpty) {
			return fmt.Errorf("cold case %q must compare nonempty complete log answers", tc.ID)
		}
		if tc.Endpoint == "patterns" && tc.Compare != "pattern_samples" {
			return fmt.Errorf("patterns case %q must compare samples", tc.ID)
		}
		switch tc.Expectation {
		case "success", "client_error", "server_error":
		default:
			return fmt.Errorf("unsupported query semantics expectation %q in case %q", tc.Expectation, tc.ID)
		}
		if tc.Window != "" {
			window, err := time.ParseDuration(tc.Window)
			if (tc.Endpoint != "query_range" && tc.Endpoint != "patterns" && !labelList) || err != nil || window <= 0 {
				return fmt.Errorf("case %q needs a positive range window", tc.ID)
			}
		}
		if len(tc.ExpectedErrorLabels) > 0 && tc.Compare != "pipeline_error" {
			return fmt.Errorf("expected error labels in %q require a pipeline error", tc.ID)
		}
		if tc.Expectation != "success" {
			if tc.Expectation == "client_error" && tc.Compare == "pipeline_error" && tc.KnownDeviation == "" {
				continue
			}
			if tc.Compare != "" || tc.KnownDeviation != "" {
				return fmt.Errorf("error outcome %q cannot declare a success comparison", tc.ID)
			}
			continue
		}
		if tc.RequireEmptyGroup && tc.Compare != "ordered_metric_points" && tc.Compare != "metric_points" {
			return fmt.Errorf("case %q requires empty and named groups with a full metric comparison", tc.ID)
		}
		metric := tc.ExpectResultType == "matrix" || tc.ExpectResultType == "vector"
		switch tc.Compare {
		case "empty_label_list":
			if !labelList {
				return fmt.Errorf("case %q needs a label endpoint", tc.ID)
			}
		case "pattern_samples":
			if tc.Endpoint != "patterns" || tc.Window != "1h" || tc.Step != "" || !tc.RequireNonEmpty {
				return fmt.Errorf("patterns case %q needs a nonempty one-hour chart at the derived step", tc.ID)
			}
		case "detected_field_sample":
			if tc.Endpoint != "detected_fields" || tc.LineLimit <= 0 || len(tc.ExpectedFields) == 0 {
				return fmt.Errorf("detected field case %q needs the sample endpoint, line limit and field labels", tc.ID)
			}
		case "log_entries":
			if tc.ExpectResultType != "streams" {
				return fmt.Errorf("log-entry case %q must expect streams", tc.ID)
			}
		case "series_count", "metric_keys", "metric_points", "ordered_metric_points", "ranked_values", "any_non_empty":
			if !metric {
				return fmt.Errorf("metric comparison %q must expect a matrix or vector", tc.ID)
			}
			if tc.Endpoint == "query_range" && tc.Step == "" {
				return fmt.Errorf("metric range case %q needs an explicit step", tc.ID)
			}
		default:
			return fmt.Errorf("unsupported comparison %q in case %q", tc.Compare, tc.ID)
		}
		if tc.Compare == "any_non_empty" {
			if tc.KnownDeviation == "" || !tc.RequireNonEmpty {
				return fmt.Errorf("availability case %q needs an accepted registry deviation and nonempty data", tc.ID)
			}
		} else if tc.KnownDeviation != "" {
			return fmt.Errorf("case %q cannot waive a strict comparison with a deviation", tc.ID)
		}
	}
	for _, tc := range matrix.Cases {
		if tc.RequireEmptyResult && (tc.SourceControl == "" || tc.RequireNonEmpty || tc.Expectation != "success" || tc.Compare != "metric_points") {
			return fmt.Errorf("empty metric case %q requires a source control and strict empty-only comparison", tc.ID)
		}
		if tc.SourceControl != "" {
			source, ok := qualityCases[tc.SourceControl]
			if !ok || source.ID == tc.ID || source.SourceControl != "" || source.Expectation != "success" || source.Endpoint != "query" || source.ExpectResultType != "vector" || source.Compare != "metric_points" || !source.RequireNonEmpty || tc.Expectation != "success" || tc.Compare != "metric_points" {
				return fmt.Errorf("case %q references an invalid positive source control %q", tc.ID, tc.SourceControl)
			}
		}
	}
	performanceIDs := make(map[string]bool, len(matrix.PerformanceCases))
	for _, perf := range matrix.PerformanceCases {
		if perf.ID == "" || performanceIDs[perf.ID] || perf.Category == "" || (perf.CaseID == "") == (perf.Query == "") {
			return fmt.Errorf("invalid or duplicate performance case %q", perf.ID)
		}
		performanceIDs[perf.ID] = true
		if perf.CaseID != "" && !qualitySuccess[perf.CaseID] {
			return fmt.Errorf("performance case %q references unknown or unsuccessful quality case %q", perf.ID, perf.CaseID)
		}
		if sharedID, ok := qualityQueries[perf.Query]; perf.Query != "" && ok {
			return fmt.Errorf("performance case %q duplicates quality query %q instead of referencing it", perf.ID, sharedID)
		}
	}
	return nil
}

func loadQuerySemanticsOperations(t *testing.T) querySemanticsOperations {
	t.Helper()

	data, err := os.ReadFile("query-semantics-operations.json")
	if err != nil {
		t.Fatalf("read query semantics operations inventory: %v", err)
	}
	var inventory querySemanticsOperations
	if err := json.Unmarshal(data, &inventory); err != nil {
		t.Fatalf("decode query semantics operations inventory: %v", err)
	}
	if inventory.Description == "" || len(inventory.Operations) == 0 {
		t.Fatal("query semantics operations inventory must not be empty")
	}
	for _, op := range inventory.Operations {
		if op.Name == "" || op.Category == "" || len(op.Cases) == 0 {
			t.Fatalf("invalid query semantics operation inventory entry: %+v", op)
		}
	}
	return inventory
}

func querySemanticsParams(tc querySemanticsCase, evaluation time.Time) url.Values {
	evaluation = querySemanticsEvaluation(tc, evaluation)
	params := url.Values{}
	params.Set("query", tc.Query)
	if tc.Endpoint != "query" {
		window := 10 * time.Minute
		if tc.Window != "" {
			// The manifest validator checks the optional request window before any row runs.
			window, _ = time.ParseDuration(tc.Window)
		}
		params.Set("start", fmt.Sprintf("%d", evaluation.Add(-window).UnixNano()))
		params.Set("end", fmt.Sprintf("%d", evaluation.UnixNano()))
		if tc.Endpoint == "detected_fields" {
			params.Set("line_limit", strconv.Itoa(tc.LineLimit))
		} else if tc.Endpoint == "query_range" {
			params.Set("limit", "1000")
			if tc.EntryLimit > 0 {
				params.Set("limit", strconv.Itoa(tc.EntryLimit))
				params.Set("direction", tc.Direction)
			}
			if tc.Step != "" {
				params.Set("step", tc.Step)
			}
		}
	} else {
		params.Set("time", fmt.Sprintf("%d", evaluation.UnixNano()))
	}
	return params
}

func querySemanticsEvaluation(tc querySemanticsCase, evaluation time.Time) time.Time {
	if strings.HasPrefix(tc.ID, "json_stored_label_") {
		return evaluation.Truncate(2 * time.Minute)
	}
	if tc.evaluationGrid == 0 {
		return evaluation
	}
	return time.Unix(0, evaluation.UnixNano()/int64(tc.evaluationGrid)*int64(tc.evaluationGrid))
}

func querySemanticsGET(t *testing.T, baseURL, endpoint string, params url.Values, tenant string) (int, string, map[string]interface{}, http.Header) {
	t.Helper()
	return doJSONGETWithHeaders(t, baseURL+"/loki/api/v1/"+endpoint+"?"+params.Encode(), tenantRequestHeaders(tenant))
}

func querySemanticsDetectedFields(t *testing.T, status int, body string) []string {
	t.Helper()
	var answer struct {
		Fields []struct {
			Label       string   `json:"label"`
			Type        string   `json:"type"`
			Cardinality int      `json:"cardinality"`
			Parsers     []string `json:"parsers"`
			JSONPath    []string `json:"jsonPath"`
		} `json:"fields"`
	}
	if status != http.StatusOK || json.Unmarshal([]byte(body), &answer) != nil {
		t.Fatalf("detected_fields status=%d: %s", status, body)
	}
	canonical := make([]string, 0, len(answer.Fields))
	for _, field := range answer.Fields {
		sort.Strings(field.Parsers)
		canonical = append(canonical, fmt.Sprintf("%s:%s:%d:%v:%v", field.Label, field.Type, field.Cardinality, field.Parsers, field.JSONPath))
	}
	sort.Strings(canonical)
	return canonical
}

func scopeQuerySemanticsQuery(query, runID string) (string, error) {
	if strings.TrimSpace(runID) == "" {
		return "", fmt.Errorf("query semantics fixture marker must not be empty")
	}
	marker := fmt.Sprintf(`query_semantics_run_id=%q`, runID)
	var scoped strings.Builder
	quote := byte(0)
	escaped := false
	selectors := 0
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if quote != 0 {
			scoped.WriteByte(ch)
			if quote == '"' && escaped {
				escaped = false
				continue
			}
			if quote == '"' && ch == '\\' {
				escaped = true
				continue
			}
			if ch == quote {
				quote = 0
			}
			continue
		}
		if ch == '"' || ch == '`' {
			quote = ch
			scoped.WriteByte(ch)
			continue
		}
		if ch == '{' {
			selectorEnd := i + 1
			selectorQuote := byte(0)
			selectorEscaped := false
			for selectorEnd < len(query) {
				selectorChar := query[selectorEnd]
				if selectorQuote != 0 {
					if selectorQuote == '"' && selectorEscaped {
						selectorEscaped = false
						selectorEnd++
						continue
					}
					if selectorQuote == '"' && selectorChar == '\\' {
						selectorEscaped = true
						selectorEnd++
						continue
					}
					if selectorChar == selectorQuote {
						selectorQuote = 0
					}
				} else if selectorChar == '"' || selectorChar == '`' {
					selectorQuote = selectorChar
				} else if selectorChar == '}' {
					break
				}
				selectorEnd++
			}
			if selectorEnd == len(query) {
				return "", fmt.Errorf("query semantics query has an unterminated stream selector")
			}
			selector := query[i+1 : selectorEnd]
			scoped.WriteByte('{')
			if strings.TrimSpace(selector) != "" {
				scoped.WriteString(selector)
				scoped.WriteByte(',')
			}
			scoped.WriteString(marker)
			scoped.WriteByte('}')
			i = selectorEnd
			selectors++
			continue
		}
		scoped.WriteByte(ch)
	}
	if selectors == 0 {
		return "", fmt.Errorf("query semantics query has no stream selector")
	}
	return scoped.String(), nil
}

func isolatedNumericTenantID(t *testing.T) string {
	t.Helper()
	var raw [4]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatalf("generate isolated numeric tenant ID: %v", err)
	}
	id := binary.BigEndian.Uint32(raw[:])
	if id == 0 {
		id = 1
	}
	return strconv.FormatUint(uint64(id), 10)
}

func TestQuerySemanticsMatrixIsolatedNumericTenantIDIsCanonicalAndUnique(t *testing.T) {
	seen := make(map[string]struct{}, 64)
	for range 64 {
		id := isolatedNumericTenantID(t)
		parsed, err := strconv.ParseUint(id, 10, 32)
		if err != nil || strconv.FormatUint(parsed, 10) != id {
			t.Fatalf("tenant ID %q is not a canonical uint32: parse error %v", id, err)
		}
		if _, ok := seen[id]; ok {
			t.Fatalf("generated duplicate tenant ID %q", id)
		}
		seen[id] = struct{}{}
	}
}

func querySemanticsResultCount(resp map[string]interface{}) int {
	data := extractMap(resp, "data")
	return len(extractArray(data, "result"))
}

func querySemanticsStatusString(resp map[string]interface{}) string {
	if resp == nil {
		return ""
	}
	if status, _ := resp["status"].(string); status != "" {
		return status
	}
	return ""
}

func querySemanticsErrorType(resp map[string]interface{}) string {
	if resp == nil {
		return ""
	}
	if errorType, _ := resp["errorType"].(string); errorType != "" {
		return errorType
	}
	return ""
}

func querySemanticsMetricKeySet(resp map[string]interface{}) []string {
	keys := querySemanticsMetricKeyOrder(resp)
	sort.Strings(keys)
	return keys
}

func querySemanticsMetricKeyOrder(resp map[string]interface{}) []string {
	data := extractMap(resp, "data")
	results := extractArray(data, "result")
	keys := make([]string, 0, len(results))
	for _, item := range results {
		entry, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		metric := extractMap(entry, "metric")
		parts := make([]string, 0, len(metric))
		for key, value := range metric {
			parts = append(parts, fmt.Sprintf("%s=%v", key, value))
		}
		sort.Strings(parts)
		keys = append(keys, strings.Join(parts, ","))
	}
	return keys
}

func TestQuerySemanticsMatrixManifest(t *testing.T) {
	matrix := loadQuerySemanticsMatrix(t)
	if matrix.Description == "" || matrix.Oracle == "" {
		t.Fatalf("query semantics matrix must describe its purpose and oracle: %+v", matrix)
	}
}

func TestQuerySemanticsMatrixLogPerformanceCasesHaveQualityContracts(t *testing.T) {
	matrix := loadQuerySemanticsMatrix(t)
	logCategories := map[string]bool{
		"parser": true, "field_filter": true, "format": true,
		"drop_keep": true, "multi_stage": true,
	}
	for _, perf := range matrix.PerformanceCases {
		if logCategories[perf.Category] && perf.CaseID == "" {
			t.Errorf("log performance case %q lacks a quality case", perf.ID)
		}
	}
}

func TestQuerySemanticsMatrixAllPerformanceCasesHaveQualityContracts(t *testing.T) {
	matrix := loadQuerySemanticsMatrix(t)
	for _, perf := range matrix.PerformanceCases {
		if perf.CaseID == "" {
			t.Errorf("performance case %q lacks a quality case", perf.ID)
		}
	}
}

func TestQuerySemanticsMatrixContractValidation(t *testing.T) {
	metric := querySemanticsCase{ID: "metric", Family: "aggregation", Endpoint: "query_range", Query: `count_over_time({app="test"}[1m])`, Step: "60", Expectation: "success", ExpectResultType: "matrix", Compare: "metric_points", RequireNonEmpty: true}
	for _, tc := range []struct {
		name string
		edit func(*querySemanticsCase)
	}{
		{"unknown_comparison", func(c *querySemanticsCase) { c.Compare = "misspelled" }},
		{"unknown_proxy", func(c *querySemanticsCase) { c.Proxy = "missing" }},
		{"cold_metric", func(c *querySemanticsCase) { c.Proxy = "cold" }},
		{"missing_comparison", func(c *querySemanticsCase) { c.Compare = "" }},
		{"metric_comparison_on_logs", func(c *querySemanticsCase) { c.ExpectResultType = "streams" }},
		{"line_comparison_on_metrics", func(c *querySemanticsCase) { c.Compare = "line_count" }},
		{"log_entry_comparison_on_metrics", func(c *querySemanticsCase) { c.Compare = "log_entries" }},
		{"missing_metric_step", func(c *querySemanticsCase) { c.Step = "" }},
		{"invalid_window", func(c *querySemanticsCase) { c.Window = "later" }},
		{"zero_window", func(c *querySemanticsCase) { c.Window = "0s" }},
		{"negative_window", func(c *querySemanticsCase) { c.Window = "-1h" }},
		{"window_on_instant", func(c *querySemanticsCase) { c.Window = "1h"; c.Endpoint = "query" }},
		{"comparison_on_error", func(c *querySemanticsCase) { c.Expectation = "client_error" }},
		{"availability_without_owner", func(c *querySemanticsCase) { c.Compare = "any_non_empty" }},
		{"deviation_on_strict_contract", func(c *querySemanticsCase) { c.KnownDeviation = "parsed-identity/dynamic-key-parsers" }},
		{"empty_without_source", func(c *querySemanticsCase) { c.RequireEmptyResult = true; c.RequireNonEmpty = false }},
		{"empty_and_nonempty", func(c *querySemanticsCase) { c.RequireEmptyResult = true }},
		{"unknown_source", func(c *querySemanticsCase) { c.SourceControl = "missing" }},
		{"recursive_source", func(c *querySemanticsCase) { c.SourceControl = c.ID }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := metric
			tc.edit(&candidate)
			if err := validateQuerySemanticsMatrix(querySemanticsMatrix{Cases: []querySemanticsCase{candidate}}); err == nil {
				t.Fatal("invalid comparison contract accepted")
			}
		})
	}
	if err := validateQuerySemanticsMatrix(querySemanticsMatrix{Cases: []querySemanticsCase{metric, metric}}); err == nil {
		t.Error("duplicate case identity accepted")
	}
	if err := validateQuerySemanticsMatrix(querySemanticsMatrix{Cases: []querySemanticsCase{metric}}); err != nil {
		t.Errorf("valid metric contract rejected: %v", err)
	}
	metric.RequireEmptyGroup = true
	if err := validateQuerySemanticsMatrix(querySemanticsMatrix{Cases: []querySemanticsCase{metric}}); err != nil {
		t.Errorf("full metric contract with empty group rejected: %v", err)
	}
	metric.RequireEmptyGroup = false
	metric.Compare = "ranked_values"
	if err := validateQuerySemanticsMatrix(querySemanticsMatrix{Cases: []querySemanticsCase{metric}}); err != nil {
		t.Errorf("valid tie-tolerant ranked metric contract rejected: %v", err)
	}
	logs := querySemanticsCase{ID: "logs", Family: "selector", Endpoint: "query_range", Query: `{app="test"}`, Expectation: "success", ExpectResultType: "streams", Compare: "log_entries"}
	if err := validateQuerySemanticsMatrix(querySemanticsMatrix{Cases: []querySemanticsCase{logs}}); err != nil {
		t.Errorf("valid exact log-entry contract rejected: %v", err)
	}
	logs.Proxy, logs.RequireNonEmpty = "cold", true
	if err := validateQuerySemanticsMatrix(querySemanticsMatrix{Cases: []querySemanticsCase{logs}}); err != nil {
		t.Errorf("valid cold log-entry contract rejected: %v", err)
	}
	logs.Compare = "line_count"
	if err := validateQuerySemanticsMatrix(querySemanticsMatrix{Cases: []querySemanticsCase{logs}}); err == nil {
		t.Error("weak line-count comparison accepted for a log case")
	}
}

func TestQuerySemanticsMatrixRawComplementControls(t *testing.T) {
	source := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1700000400,"1"]}]}}`
	if err := querySemanticsOneSource(source); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		strings.Replace(source, `"1"`, `"0"`, 1),
		strings.Replace(source, `"1"`, `"2"`, 1),
		strings.Replace(source, `"metric":{}`, `"metric":{"k":"body"}`, 1),
		strings.Replace(source, `"metric":{}`, `"metric":null`, 1),
		strings.Replace(source, `"status":"success"`, `"status":"success","warnings":["partial"]`, 1),
		`{"status":"success","data":{"resultType":"vector","result":[]}}`,
	} {
		if err := querySemanticsOneSource(body); err == nil {
			t.Fatalf("invalid source accepted: %s", body)
		}
	}
	for _, kind := range []string{"matrix", "vector"} {
		body := `{"status":"success","data":{"resultType":"` + kind + `","result":[]}}`
		if err := querySemanticsEmptyMetric(body, kind); err != nil {
			t.Fatal(err)
		}
		for _, changed := range []string{
			strings.Replace(body, `[]`, `null`, 1),
			strings.Replace(body, `[]`, `[{}]`, 1),
			strings.Replace(body, `"status":"success"`, `"status":"success","warnings":["partial"]`, 1),
			strings.Replace(body, `"resultType":"`+kind+`"`, `"resultType":"streams"`, 1),
		} {
			if err := querySemanticsEmptyMetric(changed, kind); err == nil {
				t.Fatalf("invalid empty accepted: %s", changed)
			}
		}
	}
	matrix := loadQuerySemanticsMatrix(t)
	cases := make(map[string]querySemanticsCase)
	for _, tc := range matrix.Cases {
		cases[tc.ID] = tc
	}
	count, empty := 0, 0
	for _, witness := range casefixtures.OrderedMixedParserRawComplement() {
		prefix := "mixed_raw_" + strings.ReplaceAll(witness.Name, "-", "_") + "__"
		for _, tc := range matrix.Cases {
			if !strings.HasPrefix(tc.ID, prefix) {
				continue
			}
			count++
			selector := fmt.Sprintf(`{app=%q}`, witness.Stream.Labels["app"])
			if !strings.Contains(tc.Query, selector) {
				t.Fatalf("case %s selects another witness", tc.ID)
			}
			if tc.ID != prefix+"source" && tc.SourceControl != prefix+"source" {
				t.Fatalf("case %s lacks its own source control", tc.ID)
			}
			if tc.RequireEmptyResult {
				empty++
			}
		}
		if _, ok := cases[prefix+"source"]; !ok {
			t.Fatalf("missing positive source for %s", witness.Name)
		}
	}
	if count != 91 || empty != 12 {
		t.Fatalf("raw facet contracts=%d empty=%d; want 91 and 12", count, empty)
	}
}

func TestQuerySemanticsLogEntries(t *testing.T) {
	response := func(entries ...string) string {
		return `{"data":{"result":[` + strings.Join(entries, ",") + `]}}`
	}
	first := `{"stream":{"app":"api","level":"info"},"values":[["1700000000000000001","same",{"trace_id":"one"}],["1700000000000000001","same",{"trace_id":"one"}]]}`
	reordered := `{"stream":{"level":"info","app":"api"},"values":[["1700000000000000001","same",{"trace_id":"one"}],["1700000000000000001","same",{"trace_id":"one"}]]}`
	want, err := querySemanticsLogEntries(response(first))
	if err != nil {
		t.Fatal(err)
	}
	got, err := querySemanticsLogEntries(response(reordered))
	if err != nil || !querySemanticsSameLogEntries(want, got) {
		t.Fatalf("reordered equivalent streams differ: %v, %v", got, err)
	}
	for _, changed := range []string{
		strings.Replace(first, `"level":"info"`, `"level":"error"`, 1),
		strings.Replace(first, `1700000000000000001`, `1700000000000000002`, 1),
		strings.Replace(first, `"same"`, `"changed"`, 1),
		strings.Replace(first, `"one"`, `"two"`, 1),
		strings.Replace(first, `,["1700000000000000001","same",{"trace_id":"one"}]`, ``, 1),
	} {
		other, err := querySemanticsLogEntries(response(changed))
		if err != nil {
			t.Fatal(err)
		}
		if querySemanticsSameLogEntries(want, other) {
			t.Fatalf("different log entry accepted: %s", changed)
		}
	}
	for _, malformed := range []string{`{"data":{"result":[{"stream":{},"values":[[123,"line"]]}]}}`, `{"data":{"result":[{"stream":{},"values":[["123"]]}]}}`} {
		if _, err := querySemanticsLogEntries(malformed); err == nil {
			t.Fatalf("malformed log entry accepted: %s", malformed)
		}
	}
}

func TestQuerySemanticsMatrixRequestAxis(t *testing.T) {
	evaluation := time.Unix(1700000000, 123456789)
	for _, endpoint := range []string{"query", "query_range"} {
		t.Run(endpoint, func(t *testing.T) {
			tc := querySemanticsCase{Endpoint: endpoint, Query: `rate({app="test"}[5m])`, Step: "60"}
			params := querySemanticsParams(tc, evaluation)
			if params.Get("query") != tc.Query {
				t.Fatalf("query changed: %v", params)
			}
			if endpoint == "query_range" {
				if params.Get("start") != "1699999400123456789" || params.Get("end") != "1700000000123456789" || params.Get("step") != "60" || params.Get("limit") != "1000" || params.Get("time") != "" {
					t.Fatalf("wrong shared range coordinates: %v", params)
				}
			} else if params.Get("time") != "1700000000123456789" || params.Get("start") != "" || params.Get("end") != "" {
				t.Fatalf("wrong shared instant coordinate: %v", params)
			}
		})
	}
	params := querySemanticsParams(querySemanticsCase{Endpoint: "query_range", Window: "1h", Step: "900"}, evaluation)
	if params.Get("start") != strconv.FormatInt(evaluation.Add(-time.Hour).UnixNano(), 10) || params.Get("end") != strconv.FormatInt(evaluation.UnixNano(), 10) || params.Get("step") != "900" {
		t.Fatalf("wrong explicit window coordinates: %v", params)
	}
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if !strings.HasPrefix(tc.ID, unwrapSingleInvalidLinePrefix) {
			continue
		}
		params := querySemanticsParams(tc, evaluation)
		if key := map[string]string{"query": "time", "query_range": "end"}[tc.Endpoint]; params.Get(key) != "1699999200000000000" {
			t.Fatalf("wrong shared largest-step grid for %s: %v", tc.ID, params)
		}
	}
}

func TestQuerySemanticsOperationsInventory(t *testing.T) {
	matrix := loadQuerySemanticsMatrix(t)
	inventory := loadQuerySemanticsOperations(t)

	caseIDs := make(map[string]struct{}, len(matrix.Cases))
	for _, tc := range matrix.Cases {
		caseIDs[tc.ID] = struct{}{}
	}

	seenCaseRefs := make(map[string]struct{}, len(matrix.Cases))
	for _, op := range inventory.Operations {
		for _, caseID := range op.Cases {
			if _, ok := caseIDs[caseID]; !ok {
				t.Fatalf("operation %q references unknown query semantics case %q", op.Name, caseID)
			}
			seenCaseRefs[caseID] = struct{}{}
		}
	}

	for _, tc := range matrix.Cases {
		if _, ok := seenCaseRefs[tc.ID]; !ok {
			t.Fatalf("query semantics case %q is not tracked by the operations inventory", tc.ID)
		}
	}
}

func TestQuerySemanticsPerformanceCatalog(t *testing.T) {
	matrix := loadQuerySemanticsMatrix(t)
	cases := validParityCases(t)
	if len(cases) != len(matrix.PerformanceCases) {
		t.Fatalf("resolved %d performance cases, want %d", len(cases), len(matrix.PerformanceCases))
	}
	seen := make(map[string]bool, len(cases))
	for _, tc := range cases {
		if tc.name == "" || tc.category == "" || tc.query == "" || seen[tc.name] {
			t.Fatalf("invalid resolved performance case %+v", tc)
		}
		seen[tc.name] = true
	}
	for _, id := range []string{"exact_match", "sum_by", "avg_over_time_unwrap", "vector_div", "json_two_field_filters"} {
		if !seen[id] {
			t.Errorf("focused benchmark case %q is missing", id)
		}
	}
}

func TestQuerySemanticsPerformanceLogCasesHaveStrictQualityContracts(t *testing.T) {
	matrix := loadQuerySemanticsMatrix(t)
	quality := make(map[string]querySemanticsCase, len(matrix.Cases))
	for _, tc := range matrix.Cases {
		quality[tc.ID] = tc
	}
	performance := make(map[string]querySemanticsPerformanceCase, len(matrix.PerformanceCases))
	for _, tc := range matrix.PerformanceCases {
		performance[tc.ID] = tc
	}
	for _, id := range []string{"exact_match", "regex_match", "not_equal", "regex_not_match", "line_contains", "line_not_contains", "line_regex", "line_not_regex"} {
		perf := performance[id]
		contract, ok := quality[perf.CaseID]
		if !ok || perf.Query != "" || contract.Query == "" || contract.Compare != "log_entries" {
			t.Errorf("performance scenario %q lacks a shared strict log-entry contract", id)
		}
	}
}

func TestQuerySemanticsMatrixDepthPaths(t *testing.T) {
	inventory := loadQuerySemanticsOperations(t)
	matrix := loadQuerySemanticsMatrix(t)
	cases := make(map[string]querySemanticsCase, len(matrix.Cases))
	for _, tc := range matrix.Cases {
		cases[tc.ID] = tc
	}
	matrixTests, err := os.ReadFile("query_semantics_matrix_test.go")
	if err != nil {
		t.Fatalf("read live query semantics test source: %v", err)
	}
	parserErrorTests, err := os.ReadFile("parser_error_matrix_test.go")
	if err != nil {
		t.Fatalf("read nested parser test source: %v", err)
	}
	liveTests := string(matrixTests) + string(parserErrorTests)
	seenDepths := make(map[int]bool, 3)
	seenPaths := make(map[string]bool, len(inventory.DepthPaths))
	seenParserDepths := make(map[string]bool, len(inventory.DepthPaths))
	wantStages := map[int]string{
		1: "selector,parser,parsed_field_filter",
		2: "selector,parser,parsed_field_filter,range_function",
		3: "selector,parser,parsed_field_filter,range_function,aggregation",
	}
	for _, path := range inventory.DepthPaths {
		if path.ID == "" || seenPaths[path.ID] {
			t.Fatalf("missing or duplicate depth path id %q", path.ID)
		}
		seenPaths[path.ID] = true
		if path.Depth < 1 || path.Depth > 3 {
			t.Fatalf("depth path %q has unsupported depth %d", path.ID, path.Depth)
		}
		seenDepths[path.Depth] = true
		parserDepth := fmt.Sprintf("%s:%d", path.Parser, path.Depth)
		if seenParserDepths[parserDepth] {
			t.Fatalf("duplicate parser/depth path %q", parserDepth)
		}
		seenParserDepths[parserDepth] = true
		stages := wantStages[path.Depth]
		if path.Parser == "" {
			if !querySemanticsLineFilterPath(path) {
				t.Fatalf("depth path %q without a parser must be a depth-one line filter", path.ID)
			}
			stages = "selector,line_filter"
		}
		if strings.Join(path.Stages, ",") != stages || len(path.MatrixCases) == 0 || (len(path.RegistryItems) == 0 && len(path.RegistryCases) == 0) {
			t.Fatalf("depth path %q must declare its stages, matrix cases, and registry proof", path.ID)
		}
		for _, id := range path.MatrixCases {
			tc, ok := cases[id]
			if !ok {
				t.Fatalf("depth path %q references unknown query semantics case %q", path.ID, id)
			}
			if path.Parser == "" {
				q, err := logql.ParseLogQuery(tc.Query)
				if tc.Family != "line_filter" || tc.Endpoint != "query_range" || tc.Expectation != "success" || tc.ExpectResultType != "streams" || tc.Compare != "log_entries" || !tc.RequireNonEmpty || tc.KnownDeviation != "" || err != nil || len(q.Pipeline) != 1 {
					t.Fatalf("line-filter depth path %q case %q must compare nonempty complete log answers", path.ID, id)
				}
				filter, ok := q.Pipeline[0].(*logql.LineFilterStage)
				if !ok || filter.IP || (filter.Op != logql.LineFilterMatchRe && filter.Op != logql.LineFilterExcludeRe) {
					t.Fatalf("line-filter depth path %q case %q must exercise a regexp line filter", path.ID, id)
				}
			}
		}
		for _, id := range path.RegistryItems {
			registryFile := "../../conformance/registry/" + id + ".yaml"
			contents, err := os.ReadFile(registryFile)
			if err != nil {
				t.Fatalf("depth path %q references missing registry item %q: %v", path.ID, id, err)
			}
			registryID := id[strings.LastIndex(id, "/")+1:]
			if !strings.Contains(string(contents), "id: "+registryID) {
				t.Fatalf("depth path %q registry file %q declares another id", path.ID, registryFile)
			}
		}
		for _, id := range path.RegistryCases {
			registryFile := "../../conformance/registry/cases/" + id + ".yaml"
			contents, err := os.ReadFile(registryFile)
			if err != nil {
				t.Fatalf("depth path %q references missing registry case %q: %v", path.ID, id, err)
			}
			if !strings.Contains(string(contents), "id: "+id) {
				t.Fatalf("depth path %q registry file %q declares another id", path.ID, id)
			}
		}
		if path.LiveTest == "" || !strings.Contains(liveTests, "func "+path.LiveTest+"(") {
			t.Fatalf("depth path %q references missing live Loki/proxy test %q", path.ID, path.LiveTest)
		}
		if path.RecordedEvidence != "" {
			if _, err := os.Stat(path.RecordedEvidence); err != nil {
				t.Fatalf("depth path %q references missing retained evidence %q: %v", path.ID, path.RecordedEvidence, err)
			}
		}
		for _, name := range path.RelatedTests {
			if name == path.LiveTest || !strings.HasPrefix(name, "Test") {
				t.Fatalf("depth path %q has redundant or invalid related test %q", path.ID, name)
			}
			matches, err := filepath.Glob("*_test.go")
			if err != nil {
				t.Fatal(err)
			}
			// The live test stays in this module. Related tests also cover the
			// typed LogsQL rewrite, the handler and the recorded differential.
			for _, pkg := range []string{"logsql", "proxy", "querycorpus"} {
				files, err := filepath.Glob(filepath.Join("../../internal", pkg, "*_test.go"))
				if err != nil {
					t.Fatal(err)
				}
				matches = append(matches, files...)
			}
			found := false
			for _, file := range matches {
				contents, err := os.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(string(contents), "func "+name+"(") {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("depth path %q references missing related test %q", path.ID, name)
			}
		}
	}
	for depth := 1; depth <= 3; depth++ {
		if !seenDepths[depth] {
			t.Errorf("depth inventory does not cover depth %d", depth)
		}
	}
}

// querySemanticsLineFilterPath identifies a non-parser depth path. Its cases still run the strict live comparison;
// TestQuerySemanticsMatrixDepthPaths checks the regexp operation and full-answer contract of each one.
func querySemanticsLineFilterPath(path querySemanticsDepthPath) bool {
	return path.Parser == "" && path.Depth == 1 && slices.Equal(path.Stages, []string{"selector", "line_filter"})
}

func TestQuerySemanticsMatrixCoversParserMetricDepths(t *testing.T) {
	inventory := loadQuerySemanticsOperations(t)
	matrix := loadQuerySemanticsMatrix(t)
	cases := make(map[string]querySemanticsCase, len(matrix.Cases))
	for _, tc := range matrix.Cases {
		cases[tc.ID] = tc
	}

	wantParsers := []string{"json", "logfmt", "pattern", "regexp"}
	covered := make(map[string]bool, len(wantParsers)*3)
	for _, path := range inventory.DepthPaths {
		if path.Parser == "" {
			if !querySemanticsLineFilterPath(path) {
				t.Errorf("depth path %q does not identify its parser or a line-filter path", path.ID)
			}
			continue
		}
		key := fmt.Sprintf("%s:%d", path.Parser, path.Depth)
		if covered[key] {
			t.Errorf("duplicate parser/depth path %q", key)
		}
		covered[key] = true
		for _, caseID := range path.MatrixCases {
			tc, ok := cases[caseID]
			if !ok {
				t.Errorf("depth path %q references unknown matrix case %q", path.ID, caseID)
				continue
			}
			if !strings.Contains(tc.Query, "| "+path.Parser) {
				t.Errorf("depth path %q case %q does not exercise the declared %s parser", path.ID, caseID, path.Parser)
			}
			if path.Depth >= 2 {
				if err := querySemanticsMetricDepth(tc, path.Depth); err != nil {
					t.Errorf("depth %d path %q case %q: %v", path.Depth, path.ID, caseID, err)
				}
			}
		}
	}
	for _, parser := range wantParsers {
		for depth := 1; depth <= 3; depth++ {
			if !covered[fmt.Sprintf("%s:%d", parser, depth)] {
				t.Errorf("query semantics inventory does not cover parser %q at depth %d", parser, depth)
			}
		}
	}
}

var matrixRangeWindowRE = regexp.MustCompile(`\[[0-9]+(ms|s|m|h|d|w|y)\]`)

func pushQuerySemanticsRegexpFixture(t *testing.T, at time.Time, tenant string) {
	t.Helper()
	_, keep, reject := casefixtures.MixedDotLines()
	// Each contract has rows to keep and rows to reject in both newline directions.
	pushStreamForTenant(t, at, streamDef{
		Labels: map[string]string{"app": "matrix-regexp-exact", "service_name": "matrix-regexp-exact", "query_semantics_run_id": tenant},
		Lines: []string{
			"error", "errors", "error!", "an error", "xerror", "error_x",
			"xtimeoutx", "timeouttimeoutx", "xtimeout\nx", "timeouttimeout\nx", "x\n", "xy",
			strings.Repeat("z", 9000),
			strings.Repeat("z", 8999) + "\n",
			keep, reject,
		},
	}, tenant)
}

func newQuerySemanticsNativeProxy(t *testing.T, tenant string, cold bool) (*proxy.Proxy, string) {
	t.Helper()
	return newQuerySemanticsProxy(t, tenant, cold, proxy.LabelStylePassthrough, proxy.MetadataFieldModeNative)
}

func newQuerySemanticsProxy(t *testing.T, tenant string, cold bool, labels proxy.LabelStyle, metadata proxy.MetadataFieldMode) (*proxy.Proxy, string) {
	t.Helper()
	return querySemanticsProxyWithSplit(t, tenant, cold, labels, metadata, 0)
}

func querySemanticsProxyWithSplit(t *testing.T, tenant string, cold bool, labels proxy.LabelStyle, metadata proxy.MetadataFieldMode, split time.Duration) (*proxy.Proxy, string) {
	t.Helper()
	cfg := proxy.Config{
		QueryRangeWindowingEnabled: split > 0, QueryRangeAlignWindows: split > 0, QueryRangeSplitInterval: split,
		BackendURL: vlURL, Cache: cache.NewDisabled(), LogLevel: "error",
		LabelStyle: labels, MetadataFieldMode: metadata, EmitStructuredMetadata: true,
		TenantMap: map[string]proxy.TenantMapping{tenant: {AccountID: tenant, ProjectID: "0"}},
	}
	if cold {
		// Both recipients reuse the actual stack pin. This proves cold routing, not a mixed-version deployment.
		cfg.ColdBackend = proxy.ColdBackendConfig{Enabled: true, URL: vlURL, Boundary: time.Nanosecond, Overlap: time.Nanosecond}
	}
	p, err := proxy.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := p.ValidateBackendVersionCompatibility(ctx); err != nil {
		t.Fatal(err)
	}
	p.Init()
	mux := http.NewServeMux()
	p.RegisterProxyRoutes(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	waitForReady(t, server.URL+"/ready", 10*time.Second)
	return p, server.URL
}

// Reuse the matrix's exact contracts without ingesting its unrelated production fixtures or flushing shared data.
// conformance: semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path, semantics/regexp-cold-tier-inexact-below-vl-1-56
func TestQuerySemanticsMatrixRegexpExact(t *testing.T) {
	runQuerySemanticsRegexpExact(t)
}

// Reuse the same matrix contracts in the existing pinned and supported-version VictoriaLogs jobs.
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path, semantics/regexp-cold-tier-inexact-below-vl-1-56
func TestVLCapability_RegexpExact(t *testing.T) {
	runQuerySemanticsRegexpExact(t)
}

func runQuerySemanticsRegexpExact(t *testing.T) {
	t.Helper()
	waitForReady(t, lokiURL+"/ready", 30*time.Second)
	tenant := isolatedNumericTenantID(t)
	evaluation := time.Now().Add(-time.Minute).Truncate(time.Minute)
	t.Logf("regexp fixture tenant=%s evaluation=%s", tenant, evaluation.UTC().Format(time.RFC3339))
	pushQuerySemanticsRegexpFixture(t, evaluation.Add(-time.Minute), tenant)
	selector := fmt.Sprintf(`{app="matrix-regexp-exact",query_semantics_run_id=%q}`, tenant)
	vlFilter := fmt.Sprintf(`app:="matrix-regexp-exact" query_semantics_run_id:=%q`, tenant)
	waitForFixtureRawRowsOnBothBackends(t, vlFilter, selector, evaluation.Add(-10*time.Minute), evaluation, 16, tenant)
	_, hotURL := newQuerySemanticsNativeProxy(t, tenant, false)
	cold, coldURL := newQuerySemanticsNativeProxy(t, tenant, true)
	if cold.ColdRouter().Route(evaluation.Add(-10*time.Minute).UnixNano(), evaluation.UnixNano()) != proxy.RouteColdOnly {
		t.Fatal("regexp fixture did not select the cold-only route")
	}
	var caseIDs []string
	for _, operation := range loadQuerySemanticsOperations(t).Operations {
		if operation.Name == "line_filter_regexp_exact" {
			caseIDs = operation.Cases
		}
	}
	count := 0
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if !slices.Contains(caseIDs, tc.ID) {
			continue
		}
		count++
		t.Run(tc.ID, func(t *testing.T) {
			requireQuerySemanticsLoki(t, tc)
			base := hotURL
			if tc.Proxy == "cold" {
				base = coldURL
			}
			runQuerySemanticsStrictCase(t, base, tc, evaluation, tenant)
		})
	}
	if count != 8 {
		t.Fatalf("found %d regexp contracts, want eight", count)
	}
}

func querySemanticsMetricDepth(tc querySemanticsCase, depth int) error {
	if depth < 2 || depth > 3 {
		return fmt.Errorf("unsupported metric depth %d", depth)
	}
	metric := tc.Expectation == "success" && (tc.ExpectResultType == "matrix" || tc.ExpectResultType == "vector")
	strictError := tc.Expectation == "client_error" && tc.Compare == "pipeline_error" && tc.KnownDeviation == "" && tc.ExpectResultType == ""
	if !metric && !strictError || !matrixRangeWindowRE.MatchString(tc.Query) {
		return fmt.Errorf("must exercise a range metric with a complete result or pipeline error")
	}
	expr, err := logql.Parse(tc.Query)
	if err != nil {
		return fmt.Errorf("invalid metric: %w", err)
	}
	if depth == 3 {
		if _, ok := expr.(*logql.VectorAggregation); !ok {
			return fmt.Errorf("must exercise a typed outer aggregation")
		}
	}
	return nil
}

// conformance: semantics/reserved-field-name-case-outbound, semantics/unwrap-conversion-error-names-another-line
func TestQuerySemanticsMatrixMetricDepthContract(t *testing.T) {
	// An instant range function is a vector; its typed outer ranking has
	// the same parser/range/aggregation depth as its range counterpart.
	instant := querySemanticsCase{Query: `topk(2, sum_over_time({app="control"} | json | unwrap amount [5m]))`, Expectation: "success", Compare: "metric_points", ExpectResultType: "vector"}
	if err := querySemanticsMetricDepth(instant, 3); err != nil {
		t.Fatal(err)
	}
	control := querySemanticsCase{Query: `max(max_over_time({app="control"} | logfmt | unwrap amount [5m]))`, Expectation: "client_error", Compare: "pipeline_error"}
	if err := querySemanticsMetricDepth(control, 3); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*querySemanticsCase){
		func(c *querySemanticsCase) { c.Query = `max_over_time({app="control"} | json | unwrap v [1m])` },
		func(c *querySemanticsCase) { c.Query = `{app="control"} | json` },
		func(c *querySemanticsCase) { c.Query = `max(` },
		func(c *querySemanticsCase) { c.Compare = "" },
		func(c *querySemanticsCase) { c.Expectation = "server_error" },
		func(c *querySemanticsCase) { c.ExpectResultType = "streams" },
		func(c *querySemanticsCase) { c.KnownDeviation = "semantics/unwrap-conversion-error-names-another-line" },
	} {
		candidate := control
		edit(&candidate)
		if err := querySemanticsMetricDepth(candidate, 3); err == nil {
			t.Errorf("invalid metric depth contract accepted: %+v", candidate)
		}
	}
	for _, depth := range []int{0, 1, 4} {
		if err := querySemanticsMetricDepth(control, depth); err == nil {
			t.Errorf("unsupported metric depth %d accepted", depth)
		}
	}
}

// querySemanticsPipelineError is the matrix's complete error comparison, shared by the full and focused runs.
func querySemanticsPipelineResponse(status int, contentType string) error {
	if status != http.StatusBadRequest || contentType != "text/plain; charset=utf-8" {
		return fmt.Errorf("pipeline response status=%d content-type=%q, want 400 text/plain; charset=utf-8", status, contentType)
	}
	return nil
}

func querySemanticsPipelineError(tc querySemanticsCase, proxyBody, lokiBody string) error {
	got, want := proxyBody, lokiBody
	if !strings.HasPrefix(want, "pipeline error:") || got != want {
		return fmt.Errorf("pipeline error %q, Loki %q", got, want)
	}
	for name, value := range tc.ExpectedErrorLabels {
		if !strings.Contains(want, name+"="+strconv.Quote(value)) {
			return fmt.Errorf("Loki error missing %s=%q: %s", name, value, want)
		}
	}
	return nil
}

// conformance: semantics/reserved-field-name-case-outbound, semantics/unwrap-conversion-error-names-another-line
func TestQuerySemanticsMatrixPipelineErrorContract(t *testing.T) {
	if err := querySemanticsPipelineResponse(http.StatusBadRequest, "text/plain; charset=utf-8"); err != nil {
		t.Fatal(err)
	}
	for _, response := range []struct {
		status      int
		contentType string
	}{
		{http.StatusNotFound, "text/plain; charset=utf-8"},
		{http.StatusBadRequest, "application/json"},
		{http.StatusBadRequest, ""},
	} {
		if err := querySemanticsPipelineResponse(response.status, response.contentType); err == nil {
			t.Errorf("inexact pipeline status/content-type accepted: %+v", response)
		}
	}

	c := querySemanticsCase{ExpectedErrorLabels: map[string]string{"id": "only-invalid"}}
	const body = `pipeline error: id="only-invalid" v="abc"`
	if err := querySemanticsPipelineError(c, body, body); err != nil {
		t.Fatal(err)
	}
	for _, bodies := range [][2]string{
		{body, body + "\n"},
		{strings.ReplaceAll(body, "only-invalid", "another-line"), body},
		{strings.ReplaceAll(body, "abc", "different-detail"), body},
		{`pipeline error: v="abc"`, `pipeline error: v="abc"`},
		{`not a pipeline error`, `not a pipeline error`},
	} {
		if err := querySemanticsPipelineError(c, bodies[0], bodies[1]); err == nil {
			t.Errorf("inexact pipeline error accepted: %q / %q", bodies[0], bodies[1])
		}
	}
}

// runQuerySemanticsStrictCase serves one typed row without the general fixture setup. Callers seed their isolated
// app/run-id once; both focused controls and the full matrix use the same complete-answer comparisons below.
func runQuerySemanticsStrictCase(t *testing.T, proxyBaseURL string, tc querySemanticsCase, evaluation time.Time, tenant string) {
	t.Helper()
	params := querySemanticsParams(tc, evaluation)
	query, err := scopeQuerySemanticsQuery(tc.Query, tc.fixtureRunID(tenant))
	if err != nil {
		t.Fatal(err)
	}
	params.Set("query", query)
	proxyStatus, proxyBody, proxyResp, proxyHeaders := querySemanticsGET(t, proxyBaseURL, tc.Endpoint, params, tenant)
	lokiStatus, lokiBody, lokiResp, lokiHeaders := querySemanticsGET(t, lokiURL, tc.Endpoint, params, tenant)
	querySemanticsStrictAnswers(t, tc, proxyStatus, lokiStatus, proxyBody, lokiBody, proxyResp, lokiResp, proxyHeaders, lokiHeaders)
}

func querySemanticsStrictAnswers(t *testing.T, tc querySemanticsCase, proxyStatus, lokiStatus int, proxyBody, lokiBody string, proxyResp, lokiResp map[string]interface{}, proxyHeaders, lokiHeaders http.Header) {
	t.Helper()
	if tc.KnownDeviation != "" {
		t.Fatal("focused strict comparison cannot accept a known deviation")
	}
	switch {
	case tc.Expectation == "client_error" && tc.Compare == "pipeline_error":
		if got, want := proxyHeaders.Get("Content-Type"), lokiHeaders.Get("Content-Type"); got != want || want == "" {
			t.Fatalf("pipeline error Content-Type %q, Loki %q", got, want)
		}
		if err := querySemanticsPipelineResponse(lokiStatus, lokiHeaders.Get("Content-Type")); err != nil {
			t.Fatal(err)
		}
		if proxyStatus != http.StatusBadRequest || lokiStatus != http.StatusBadRequest {
			t.Fatalf("expected 400 from both backends, proxy=%d Loki=%d proxyBody=%s lokiBody=%s", proxyStatus, lokiStatus, proxyBody, lokiBody)
		}
		if err := querySemanticsPipelineError(tc, proxyBody, lokiBody); err != nil {
			t.Fatal(err)
		}
		if got, want := querySemanticsStatusString(proxyResp), querySemanticsStatusString(lokiResp); got != "" && want != "" && got != want {
			t.Fatalf("payload status %q, Loki %q", got, want)
		}
		if got, want := querySemanticsErrorType(proxyResp), querySemanticsErrorType(lokiResp); got != "" && want != "" && got != want {
			t.Fatalf("errorType %q, Loki %q", got, want)
		}
		t.Logf("matrix_case id=%s status=%d complete_error=%q", tc.ID, proxyStatus, strings.TrimSpace(proxyBody))
	case tc.Expectation == "success" && (tc.Compare == "metric_points" || tc.Compare == "ordered_metric_points" || tc.Compare == "ranked_values"):
		if proxyStatus != http.StatusOK || lokiStatus != http.StatusOK || !checkStatus(proxyResp) || !checkStatus(lokiResp) {
			t.Fatalf("expected successful metric answers, proxy=%d %s Loki=%d %s", proxyStatus, proxyBody, lokiStatus, lokiBody)
		}
		proxyType, lokiType := extractMap(proxyResp, "data")["resultType"], extractMap(lokiResp, "data")["resultType"]
		if proxyType != lokiType || tc.ExpectResultType != "" && proxyType != tc.ExpectResultType {
			t.Fatalf("resultType proxy=%v Loki=%v expected=%s", proxyType, lokiType, tc.ExpectResultType)
		}
		querySemanticsCompareMetricPoints(t, tc, proxyBody, lokiBody, proxyResp, lokiResp)
	case tc.Expectation == "success" && tc.Compare == "detected_field_sample":
		want := querySemanticsDetectedFields(t, lokiStatus, lokiBody)
		var labels []string
		for _, spec := range want {
			label, _, _ := strings.Cut(spec, ":")
			labels = append(labels, label)
		}
		if strings.Join(labels, ",") != strings.Join(tc.ExpectedFields, ",") {
			t.Fatalf("Loki sample fields: got %v want %v", labels, tc.ExpectedFields)
		}
		if got := querySemanticsDetectedFields(t, proxyStatus, proxyBody); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("proxy fields %v; Loki %v", got, want)
		}
	case tc.Expectation == "success" && tc.Compare == "log_entries":
		if proxyStatus != http.StatusOK || lokiStatus != http.StatusOK || !checkStatus(proxyResp) || !checkStatus(lokiResp) {
			t.Fatalf("expected successful log answers, proxy=%d %s Loki=%d %s", proxyStatus, proxyBody, lokiStatus, lokiBody)
		}
		proxyType, lokiType := extractMap(proxyResp, "data")["resultType"], extractMap(lokiResp, "data")["resultType"]
		if proxyType != lokiType || tc.ExpectResultType != "" && proxyType != tc.ExpectResultType {
			t.Fatalf("resultType proxy=%v Loki=%v expected=%s", proxyType, lokiType, tc.ExpectResultType)
		}
		querySemanticsCompareLogEntries(t, tc, proxyBody, lokiBody)
		if tc.EntryLimit > 0 && !reflect.DeepEqual(extractMap(proxyResp, "data")["result"], extractMap(lokiResp, "data")["result"]) {
			t.Fatalf("ordered streams differ for %s at limit %d: proxy=%s Loki=%s", tc.ID, tc.EntryLimit, proxyBody, lokiBody)
		}
	default:
		t.Fatalf("unsupported strict comparison for %s: %s/%s", tc.ID, tc.Expectation, tc.Compare)
	}
}

func querySemanticsCompareMetricPoints(t *testing.T, tc querySemanticsCase, proxyBody, lokiBody string, proxyResp, lokiResp map[string]interface{}) {
	t.Helper()
	// Range-series order is unspecified, even for sort. Preserve
	// full label/point and empty-group checks independently.
	// https://grafana.com/docs/loki/latest/query/metric_queries/#result-ordering
	if tc.RequireEmptyGroup {
		want := querySemanticsMetricKeyOrder(lokiResp)
		if len(want) < 2 || !slices.Contains(want, "") {
			t.Fatalf("expected Loki to return the empty set and named groups, got %q", want)
		}
	}
	if tc.Compare == "ordered_metric_points" {
		got, want := querySemanticsMetricKeyOrder(proxyResp), querySemanticsMetricKeyOrder(lokiResp)
		if !slices.Equal(got, want) {
			t.Fatalf("metric series order %v, Loki %v", got, want)
		}
	}
	if strings.HasPrefix(tc.ID, "unwrap_alike_keys_") && querySemanticsResultCount(lokiResp) != 2 {
		t.Fatalf("expected east and west series: %s", lokiBody)
	}
	compareQuerySemanticsMetricPoints(t, tc, lokiBody, proxyBody)
}

func querySemanticsCompareLogEntries(t *testing.T, tc querySemanticsCase, proxyBody, lokiBody string) {
	t.Helper()
	proxyEntries, err := querySemanticsLogEntries(proxyBody)
	if err != nil {
		t.Fatalf("proxy log entries: %v", err)
	}
	lokiEntries, err := querySemanticsLogEntries(lokiBody)
	if err != nil {
		t.Fatalf("Loki log entries: %v", err)
	}
	if tc.RequireNonEmpty && (len(proxyEntries) == 0 || len(lokiEntries) == 0) {
		t.Fatalf("expected non-empty log entries for %s, proxy=%d Loki=%d", tc.ID, len(proxyEntries), len(lokiEntries))
	}
	if !querySemanticsSameLogEntries(proxyEntries, lokiEntries) {
		t.Fatalf("log-entry mismatch for %s: proxy=%v Loki=%v", tc.ID, proxyEntries, lokiEntries)
	}
}

func compareQuerySemanticsMetricPoints(t *testing.T, tc querySemanticsCase, lokiBody, proxyBody string) {
	t.Helper()
	responses := make([]map[string]map[string]string, 0, 2)
	for _, backend := range []struct{ name, body string }{{"Loki", lokiBody}, {"proxy", proxyBody}} {
		var response map[string]interface{}
		decoder := json.NewDecoder(strings.NewReader(backend.body))
		decoder.UseNumber()
		if err := decoder.Decode(&response); err != nil {
			t.Fatalf("%s metric JSON: %v", backend.name, err)
		}
		if warnings, ok := response["warnings"].([]interface{}); ok && len(warnings) != 0 {
			t.Fatalf("%s returned partial metric data with warnings: %v", backend.name, warnings)
		}
		samples, err := metricparity.DecodeSamples(response)
		if err != nil {
			t.Fatalf("%s metric samples: %v", backend.name, err)
		}
		responses = append(responses, samples)
	}
	compare := metricparity.Difference
	if tc.Compare == "ranked_values" {
		compare = metricparity.RankedValuesDifference
	}
	if err := compare(responses[0], responses[1], tc.RequireNonEmpty); err != nil {
		t.Fatalf("%s: %v", tc.ID, err)
	}
}

func waitQuerySemanticsAlikeKeys(t *testing.T, evaluation time.Time, tenant string) {
	t.Helper()
	for _, job := range []string{"ka", "kf", "kn"} {
		waitForFixtureRawRowsOnBothBackends(t, fmt.Sprintf(`job:=%q query_semantics_run_id:=%q`, job, tenant+"-alike"),
			fmt.Sprintf(`{job=%q,query_semantics_run_id=%q}`, job, tenant+"-alike"), evaluation.Add(-5*time.Minute), evaluation, 4, tenant)
	}
}

// conformance: semantics/log-cutoff-stream-order, loki_api_v1_query_range
func TestQuerySemanticsMatrixLogCutoff(t *testing.T) {
	tenant := isolatedNumericTenantID(t)
	// The cutoff reader operates on the translated Loki profile used by Compose.
	_, target := newQuerySemanticsProxy(t, tenant, false, proxy.LabelStyleUnderscores, proxy.MetadataFieldModeTranslated)
	const split = 15 * time.Minute
	_, aligned := querySemanticsProxyWithSplit(t, tenant, false, proxy.LabelStyleUnderscores, proxy.MetadataFieldModeTranslated, split)
	// The 10-minute control crosses an alignment boundary on every run.
	evaluation := time.Now().Add(-time.Minute).Truncate(split).Add(-6 * time.Minute)
	stamp := evaluation.Add(-time.Second + 123456789*time.Nanosecond)
	const streams = 36
	for i := range streams {
		pushStreamForTenant(t, stamp, streamDef{
			Labels: map[string]string{"app": "api-gateway", "service_name": "api-gateway", "pod": fmt.Sprintf("p%02d", i), "query_semantics_run_id": tenant},
			Lines:  []string{fmt.Sprintf("msg=event id=%d", i)},
		}, tenant)
	}
	forceVLFlush(t)
	waitForFixtureRawRowsOnBothBackends(t, fmt.Sprintf(`app:="api-gateway" query_semantics_run_id:=%q`, tenant),
		fmt.Sprintf(`{app="api-gateway",query_semantics_run_id=%q}`, tenant), evaluation.Add(-time.Minute), evaluation, streams, tenant)
	count := 0
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if tc.ID != "log_cutoff_forward" && tc.ID != "log_cutoff_backward" {
			continue
		}
		count++
		for _, limit := range []int{1, tc.EntryLimit, 3, 10, streams - 1, streams, streams + 1} {
			tc.EntryLimit = limit
			t.Run(fmt.Sprintf("%s/%d", tc.ID, limit), func(t *testing.T) {
				runQuerySemanticsStrictCase(t, target, tc, evaluation, tenant)
				t.Run("aligned", func(t *testing.T) { runQuerySemanticsStrictCase(t, aligned, tc, evaluation, tenant) })
			})
		}
	}
	if count != 2 {
		t.Fatalf("found %d log cutoff controls, want both directions", count)
	}
}

// conformance: semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-bare-root-json-nested-next-to-dotted, loki_api_v1_query_range
func TestQuerySemanticsMatrixAlikeKeys(t *testing.T) {
	tenant := isolatedNumericTenantID(t)
	// Use the compose parity profile. Passthrough deliberately preserves
	// zone.code, so it cannot exercise the zone_code collision.
	_, translatedURL := newQuerySemanticsProxy(t, tenant, false, proxy.LabelStyleUnderscores, proxy.MetadataFieldModeTranslated)
	evaluation := time.Now().Add(-time.Minute).Truncate(time.Minute)
	pushQuerySemanticsAlikeKeys(t, evaluation, tenant)
	forceVLFlush(t)
	waitQuerySemanticsAlikeKeys(t, evaluation, tenant)
	count := 0
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if strings.HasPrefix(tc.ID, "unwrap_alike_keys_") {
			count++
			t.Run(tc.ID, func(t *testing.T) { runQuerySemanticsStrictCase(t, translatedURL, tc, evaluation, tenant) })
		}
	}
	if count != 3 {
		t.Fatalf("found %d alike-key controls, want JSON, logfmt and nested JSON", count)
	}
}

// Separate these streams from the broad matrix selectors. A last-key-wins
// parser moves the two larger values to the wrong series.
func pushQuerySemanticsAlikeKeys(t *testing.T, evaluation time.Time, tenant string) {
	t.Helper()
	runID := tenant + "-alike"
	for job, lines := range map[string][]string{
		"kn": {
			`{"zone.code":"east","duration_ms":11}`, `{"zone.code":"west","duration_ms":17}`,
			`{"zone":{"code":"east"},"zone.code":"west","duration_ms":3}`,
			`{"zone.code":"west","duration_ms":23}`,
		},
		"ka": {
			`{"zone.code":"east","duration_ms":1}`, `{"zone_code":"east","duration_ms":3}`,
			`{"zone.code":"east","zone_code":"west","duration_ms":7}`,
			`{"zone_code":"west","zone.code":"east","duration_ms":13}`,
		},
		"kf": {
			`zone.code=east duration_ms=1`, `zone_code=east duration_ms=3`,
			`zone.code=east zone_code=west duration_ms=7`,
			`zone_code=west zone.code=east duration_ms=13`,
		},
	} {
		pushStreamForTenant(t, evaluation.Add(-90*time.Second), streamDef{
			Labels: map[string]string{"job": job, "service_name": "api", "query_semantics_run_id": runID},
			Lines:  lines,
		}, tenant)
	}
}

func pushQuerySemanticsUnwrapSingleInvalidLine(t *testing.T, evaluation time.Time, tenant string) time.Time {
	t.Helper()
	found := false
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if tc.ID == "unwrap_single_invalid_line_instant" {
			evaluation = querySemanticsEvaluation(tc, evaluation)
			found = true
			break
		}
	}
	if !found {
		t.Fatal("single-invalid-line fixture has no typed instant control")
	}
	pushStreamForTenant(t, evaluation.Add(-15*time.Second), streamDef{
		Labels: map[string]string{"app": "matrix-unwrap-single-error", "service_name": "matrix-unwrap-single-error", "query_semantics_run_id": tenant},
		Lines:  []string{`amount=abc id=only-invalid`}, StructuredMetadata: map[string]string{"detected_level": "error"},
	}, tenant)
	// The outer sum can stop parsing after _TIME. Keep the witness in
	// the stream labels so Loki names it even with that optimization.
	pushStreamForTenant(t, evaluation.Add(-15*time.Second), streamDef{
		Labels: map[string]string{"app": "matrix-unwrap-reserved-error", "service_name": "api-gateway", "id": "only-invalid", "query_semantics_run_id": tenant + "-reserved"},
		Lines:  []string{`_TIME=abc`}, StructuredMetadata: map[string]string{"detected_level": "error"},
	}, tenant)
	return evaluation
}

// One invalid candidate holds the complete error series to Loki. This control does not close the open difference
// in which of several invalid lines is named by an error.
//
// conformance: semantics/reserved-field-name-case-outbound, semantics/unwrap-conversion-error-names-another-line, loki_api_v1_query, loki_api_v1_query_range
func TestQuerySemanticsMatrixUnwrapSingleInvalidLine(t *testing.T) {
	runQuerySemanticsUnwrapSingleInvalidLine(t)
}

// conformance: semantics/reserved-field-name-case-outbound, semantics/unwrap-conversion-error-names-another-line
func TestVLCapability_UnwrapSingleInvalidLine(t *testing.T) {
	runQuerySemanticsUnwrapSingleInvalidLine(t)
}

func waitQuerySemanticsUnwrapSingleInvalidLine(t *testing.T, evaluation time.Time, tenant string) {
	t.Helper()
	for _, fixture := range []struct{ app, runID string }{
		{"matrix-unwrap-single-error", tenant},
		{"matrix-unwrap-reserved-error", tenant + "-reserved"},
	} {
		selector := fmt.Sprintf(`{app=%q,query_semantics_run_id=%q}`, fixture.app, fixture.runID)
		waitForFixtureRawRowsOnBothBackends(t, fmt.Sprintf(`app:=%q query_semantics_run_id:=%q`, fixture.app, fixture.runID), selector, evaluation.Add(-5*time.Minute), evaluation, 1, tenant)
	}
}

func runQuerySemanticsUnwrapSingleInvalidLine(t *testing.T) {
	t.Helper()
	waitForReady(t, lokiURL+"/ready", 30*time.Second)
	tenant := isolatedNumericTenantID(t)
	_, nativeURL := newQuerySemanticsNativeProxy(t, tenant, false)
	evaluation := pushQuerySemanticsUnwrapSingleInvalidLine(t, time.Now().Add(-time.Minute), tenant)
	waitQuerySemanticsUnwrapSingleInvalidLine(t, evaluation, tenant)
	count := 0
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if strings.HasPrefix(tc.ID, unwrapSingleInvalidLinePrefix) {
			count++
			t.Run(tc.ID, func(t *testing.T) { runQuerySemanticsStrictCase(t, nativeURL, tc, evaluation, tenant) })
		}
	}
	if count != 8 {
		t.Fatalf("found %d single-invalid-line controls, want instant and three range grids per key", count)
	}
}

// Keep a zero-only counter, both zero and nonzero sizes, and a real duration in the same sample.
func pushDetectedFieldTypes(t *testing.T, at time.Time, tenant string) {
	t.Helper()
	push := func(format string, lines ...string) {
		t.Helper()
		pushStreamForTenant(t, at, streamDef{
			Labels: map[string]string{"app": "matrix-types", "service_name": "matrix-types", "level": "info", "format": format, "query_semantics_run_id": tenant},
			Lines:  lines,
		}, tenant)
	}
	push("logfmt", `size_bytes=0 retries=0 ttl=0s`, `size_bytes=42 retries=0 ttl=3s`)
	push("json", `{"size_bytes":"0","retries":"0","ttl":"0s"}`, `{"size_bytes":"42","retries":"0","ttl":"3s"}`)
}

// conformance: drilldown/detected-fields-type-inference, loki_api_v1_detected_fields
func TestVLCapability_DetectedFieldsTypes(t *testing.T) {
	tenant := isolatedNumericTenantID(t)
	server := numericRoutingServer(t, func(c *proxy.Config) {
		c.LabelStyle = proxy.LabelStyleUnderscores
		c.MetadataFieldMode = proxy.MetadataFieldModeTranslated
		c.EmitStructuredMetadata = true
		c.TenantMap = map[string]proxy.TenantMapping{tenant: {AccountID: tenant, ProjectID: "0"}}
	})
	evaluation := time.Now().Add(-time.Minute)
	pushDetectedFieldTypes(t, evaluation.Add(-time.Minute), tenant)
	waitForFixtureRawRowsOnBothBackends(t, fmt.Sprintf(`app:="matrix-types" query_semantics_run_id:=%q`, tenant),
		fmt.Sprintf(`{app="matrix-types",query_semantics_run_id=%q}`, tenant), evaluation.Add(-10*time.Minute), evaluation, 4, tenant)
	count := 0
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if strings.HasPrefix(tc.ID, "detected_fields_types_") {
			count++
			t.Run(tc.ID, func(t *testing.T) { runQuerySemanticsStrictCase(t, server.URL, tc, evaluation, tenant) })
		}
	}
	if count != 3 {
		t.Fatalf("found %d detected field type cases, want bare logfmt, Drilldown and JSON", count)
	}
}

// conformance: semantics/json-parser-error-conditional-unpack, semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-bare-root-json-nested-next-to-dotted, loki_api_v1_query, loki_api_v1_query_range, loki_api_v1_detected_fields, range_function-count-over-time, range_function-rate, parser-json, parser-logfmt, parser-pattern, parser-regexp, semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path, semantics/regexp-cold-tier-inexact-below-vl-1-56, semantics/metric-sample-precision, semantics/logfmt-level-group-membership-residual
// conformance: semantics/empty-label-list-omits-data, loki_api_v1_labels, loki_api_v1_label_name_values
func TestQuerySemanticsMatrix(t *testing.T) {
	waitForReady(t, proxyURL+"/ready", 30*time.Second)
	waitForReady(t, lineKeysProxyURL+"/ready", 30*time.Second)
	waitForReady(t, lokiURL+"/ready", 30*time.Second)
	// Use a unique canonical numeric tenant. The local stack enables numeric
	// passthrough (AccountID=<OrgID>, ProjectID=0), so this isolates the matrix
	// without changing its tenant-map configuration or shared A/B data.
	tenant := isolatedNumericTenantID(t)
	t.Logf("using isolated numeric tenant %s for query semantics fixtures", tenant)
	ingestionAnchor = time.Now().Add(-3 * time.Minute)
	ingestRichTestDataForTenant(t, tenant, ingestionAnchor)
	pushDetectedFieldTypes(t, ingestionAnchor, tenant)
	// Distinct source streams collapse to the same kept labels. The separate
	// one-row error fixture makes the complete failing series deterministic.
	for _, pod := range []string{"a", "b"} {
		pushStreamForTenant(t, ingestionAnchor, streamDef{
			Labels: map[string]string{"app": "matrix-mixed-keep", "service_name": "matrix-mixed-keep", "x": "stored", "pod": pod, "query_semantics_run_id": tenant},
			Lines:  []string{"{}"},
		}, tenant)
	}
	pushStreamForTenant(t, ingestionAnchor, streamDef{
		Labels: map[string]string{"app": "matrix-mixed-error", "service_name": "matrix-mixed-error", "query_semantics_run_id": tenant},
		Lines:  []string{"tenant_id=amber"}, StructuredMetadata: map[string]string{"detected_level": "error", "region": "west"},
	}, tenant)
	// Only the first body has amount, and only the second has a colliding
	// detected_level key. Neither stream labels nor stored VL fields supply a level.
	pushStreamForTenant(t, ingestionAnchor, streamDef{
		Labels: map[string]string{"app": "matrix-mixed-body-level", "service_name": "matrix-mixed-body-level", "query_semantics_run_id": tenant},
		Lines:  []string{`level=error msg="r1" amount=1`, `level=error detected_level=shadow`},
	}, tenant)
	// The parsed value restriction's rows: a logfmt line with an escaped quote, and a JSON line whose nested key
	// spells the filtered label (upstream.service read as upstream_service), which Loki's parsers and VictoriaLogs'
	// unpack read differently, so the parse-risk probe sends a metric with an exact filter after the parser to the
	// raw-row evaluator, whose read the restriction narrows (registry case semantics/parsed-value-restriction).
	for _, level := range []string{"error", "info"} {
		pushStreamForTenant(t, ingestionAnchor, streamDef{
			Labels: map[string]string{"app": "matrix-restriction", "env": "production", "level": level, "query_semantics_run_id": tenant},
			Lines: []string{
				`level=` + level + ` msg="db \"pool\" exhausted" db=payments table=orders`,
				`level=` + level + ` msg="rollback" db=payments table=users`,
				`level=` + level + ` msg="slow query" db=reports table=orders`,
				`level=` + level + ` msg="ok" db=reports table=sessions`,
			},
		}, tenant)
		pushStreamForTenant(t, ingestionAnchor, streamDef{
			Labels: map[string]string{"app": "matrix-restriction-json", "env": "production", "level": level, "query_semantics_run_id": tenant},
			Lines: []string{
				`{"level":"` + level + `","msg":"busy","upstream":{"service":"payment-service"}}`,
				`{"level":"` + level + `","msg":"ok","upstream_service":"auth-service"}`,
				`{"level":"` + level + `","msg":"retry","upstream_service":"payment-service"}`,
			},
		}, tenant)
	}
	// JSON lines VictoriaLogs stores without their line (its _msg placeholder): the proxy with
	// -json-line-fields-as-line-keys reads them as JSON lines of their fields, and the restriction keeps only the
	// placeholder rows whose field upstream_service holds the value. The env label is not "production": the proxy
	// shows such a stream with its JSON keys as labels and its line with sorted keys, which the selector-only cases
	// over every production stream compare line by line with Loki. The second stream of the selector holds one
	// stored line whose nested key spells the filtered label (upstream.service), as in matrix-restriction-json: the
	// parse-risk probes read stored lines only (the placeholder rows are left out), find it, and send the metric to
	// the raw-row evaluator. Without such a line the stats buckets answer and no read is restricted.
	pushStreamForTenant(t, ingestionAnchor, streamDef{
		Labels:         map[string]string{"app": "matrix-restriction-placeholder", "env": "placeholder", "query_semantics_run_id": tenant},
		PlaceholderMsg: true,
		Lines: []string{
			`{"level":"error","msg":"request failed","upstream_service":"payment-service"}`,
			`{"level":"info","msg":"request done","upstream_service":"auth-service"}`,
			`{"level":"warn","msg":"request slow","upstream_service":"payment-service"}`,
			`{"level":"info","msg":"request done"}`,
		},
	}, tenant)
	pushStreamForTenant(t, ingestionAnchor, streamDef{
		Labels: map[string]string{"app": "matrix-restriction-placeholder", "env": "placeholder", "line": "stored", "query_semantics_run_id": tenant},
		Lines:  []string{`{"level":"error","msg":"busy","upstream":{"service":"payment-service"}}`},
	}, tenant)
	// The restriction over lines that hold a \u escape outside the filtered key: the read keeps only the line with
	// the value and the lines with an escape and the key ID (logfmtKeyPattern), not every line with an escape.
	pushStreamForTenant(t, ingestionAnchor, streamDef{
		Labels: map[string]string{"app": "matrix-restriction-escapes", "query_semantics_run_id": tenant},
		Lines: []string{
			`level=error ID=0x5a17c0de4b9e2f8137a6d0c4e95b28f7a3c1d6e04f9b72a8c5d3e1f60b4a9c27 msg="db \"pool\" exhausted"`,
			`level=info caller=main.go:12 msg="colour \u001b[0m done"`,
			`level=warn caller=main.go:40 msg="colour \u001b[1m bold"`,
			`level=info ID=0x1111 msg="colour \u001b[0m done"`,
		},
	}, tenant)
	// Raw-complement queries retain their recorded one-minute window. Seed
	// once inside that window, not at the older general fixture anchor.
	evaluation := ingestionAnchor.Add(2 * time.Minute).Truncate(time.Minute)
	rootSumEvaluation := pushQuerySemanticsRootSumFixture(t, evaluation, tenant)
	// One invalid line falls in the gap before the last 1m
	// window. The other fixture has both lines inside it. The body cannot
	// overwrite the stream label, even when it contains a pipeline key.
	storedEnd := evaluation.Truncate(2 * time.Minute)
	for id, delta := range map[string]time.Duration{"json_stored_label_gap": 90 * time.Second, "json_stored_label_error": 15 * time.Second} {
		pushStreamForTenant(t, storedEnd.Add(-delta), streamDef{
			Labels:             map[string]string{"env": "production", "service_name": "stored-json", "pipeline": "logs/loki", "level": "info", "query_semantics_run_id": tenant + "-" + id},
			StructuredMetadata: map[string]string{"detected_level": "info"},
			Lines:              []string{`level=info msg="plain"`, `{"pipeline":"other","msg":"json"}`}, Interval: delta - 5*time.Second,
		}, tenant)
	}
	// A parsed level must not replace the stream label on the first read.
	pushStreamForTenant(t, evaluation.Add(-15*time.Second), streamDef{
		Labels: map[string]string{"app": "cache-redis", "service_name": "cache-redis", "level": "debug", "query_semantics_run_id": tenant + "-level-count"},
		Lines:  []string{"level=info msg=miss", "level=debug msg=hit"},
	}, tenant)
	// Keep the large value outside ordinary selectors and their aggregates.
	pushStreamForTenant(t, evaluation.Add(-15*time.Second), streamDef{
		Labels: map[string]string{"app": "large", "service_name": "large", "query_semantics_run_id": tenant + "-precision"},
		Lines:  []string{"amount=1e19"},
	}, tenant)
	pushQuerySemanticsAlikeKeys(t, evaluation, tenant)
	unwrapEvaluation := pushQuerySemanticsUnwrapSingleInvalidLine(t, evaluation, tenant)
	for _, witness := range casefixtures.OrderedMixedParserRawComplement() {
		labels := witness.Stream.Labels
		labels["query_semantics_run_id"] = tenant
		pushStreamForTenant(t, evaluation.Add(-15*time.Second), streamDef{
			Labels: labels, Lines: []string{witness.Stream.Entries[0].Line},
		}, tenant)
	}
	pushQuerySemanticsRegexpFixture(t, ingestionAnchor, tenant)
	forceVLFlush(t)
	waitForFixtureRawRowsOnBothBackends(t, `service_name:="stored-json"`,
		`{service_name="stored-json"}`, storedEnd.Add(-2*time.Minute), storedEnd, 4, tenant)
	waitForFixtureRawRowsOnBothBackends(t, fmt.Sprintf(`service_name:="cache-redis" query_semantics_run_id:=%q`, tenant+"-level-count"),
		fmt.Sprintf(`{service_name="cache-redis",query_semantics_run_id=%q}`, tenant+"-level-count"), evaluation.Add(-time.Minute), evaluation, 2, tenant)
	waitForFixtureRawRowsOnBothBackends(t, fmt.Sprintf(`app:="large" query_semantics_run_id:=%q`, tenant+"-precision"),
		fmt.Sprintf(`{app="large",query_semantics_run_id=%q}`, tenant+"-precision"), evaluation.Add(-time.Minute), evaluation, 1, tenant)
	waitQuerySemanticsAlikeKeys(t, evaluation, tenant)
	waitQuerySemanticsUnwrapSingleInvalidLine(t, unwrapEvaluation, tenant)
	waitQuerySemanticsRootSumFixture(t, rootSumEvaluation, tenant)
	waitForLokiMetricDataSelectorForTenant(t, `{app="api-gateway"}`, tenant)
	waitForLokiMetricDataSelectorForTenant(t, fmt.Sprintf(`{app="matrix-restriction",query_semantics_run_id=%q}`, tenant), tenant)
	waitForLokiMetricDataSelectorForTenant(t, fmt.Sprintf(`{app="matrix-restriction-json",query_semantics_run_id=%q}`, tenant), tenant)
	waitForLokiMetricDataSelectorForTenant(t, fmt.Sprintf(`{app="matrix-restriction-placeholder",query_semantics_run_id=%q}`, tenant), tenant)
	waitForLokiMetricDataSelectorForTenant(t, fmt.Sprintf(`{app="matrix-restriction-escapes",query_semantics_run_id=%q}`, tenant), tenant)
	waitForFixtureRawRowsOnBothBackends(t,
		fmt.Sprintf(`app:="matrix-regexp-exact" query_semantics_run_id:=%q`, tenant),
		fmt.Sprintf(`{app="matrix-regexp-exact",query_semantics_run_id=%q}`, tenant),
		evaluation.Add(-10*time.Minute), evaluation, 16, tenant)
	for _, witness := range casefixtures.OrderedMixedParserRawComplement() {
		selector := fmt.Sprintf(`{app=%q,query_semantics_run_id=%q}`, witness.Stream.Labels["app"], tenant)
		waitForLokiMetricDataSelectorForTenant(t, selector, tenant)
	}
	matrix := loadQuerySemanticsMatrix(t)
	var coldProxy *proxy.Proxy
	coldURL := ""
	if slices.ContainsFunc(matrix.Cases, func(tc querySemanticsCase) bool { return tc.Proxy == "cold" }) {
		coldProxy, coldURL = newQuerySemanticsNativeProxy(t, tenant, true)
	}
	// Keep fixtures inside their five-minute metric windows even if setup or
	// preceding shard tests took a long time. Minute alignment also matches
	// the reference stack's align_queries_with_step profile.
	sources := make(map[string]querySemanticsCase)
	sourcePassed := make(map[string]bool)
	for _, tc := range matrix.Cases {
		if tc.SourceControl != "" {
			for _, control := range matrix.Cases {
				if control.ID == tc.SourceControl {
					sources[control.ID] = control
				}
			}
		}
	}

	for _, tc := range matrix.Cases {
		tc := tc
		t.Run(tc.ID, func(t *testing.T) {
			requireQuerySemanticsLoki(t, tc)
			if tc.Compare == "pattern_samples" {
				runPatternsMatrixCase(t, tc)
				return
			}
			// A filtered subtest must also prove its source. Cache only completed
			// positive checks in this isolated run, never a missing or failed one.
			if control, ok := sources[tc.SourceControl]; ok && !sourcePassed[control.ID] {
				params := querySemanticsParams(control, evaluation)
				query, err := scopeQuerySemanticsQuery(control.Query, control.fixtureRunID(tenant))
				if err != nil {
					t.Fatal(err)
				}
				params.Set("query", query)
				for _, backend := range []string{proxyURL, lokiURL} {
					status, body, _, _ := querySemanticsGET(t, backend, control.Endpoint, params, tenant)
					if err := querySemanticsOneSource(body); status != http.StatusOK || err != nil {
						t.Fatalf("positive source %s on %s: status=%d error=%v body=%s", control.ID, backend, status, err, body)
					}
				}
				sourcePassed[control.ID] = true
			}
			caseEvaluation := evaluation
			if strings.HasPrefix(tc.ID, rootSumMatrixPrefix) {
				caseEvaluation = rootSumEvaluation
			}
			params := querySemanticsParams(tc, caseEvaluation)
			if tc.Proxy == "cold" && coldProxy.ColdRouter().Route(evaluation.Add(-10*time.Minute).UnixNano(), evaluation.UnixNano()) != proxy.RouteColdOnly {
				t.Fatal("cold matrix fixture did not select the cold-only route")
			}
			query, err := scopeQuerySemanticsQuery(params.Get("query"), tc.fixtureRunID(tenant))
			if err != nil && tc.Expectation == "success" {
				t.Fatalf("scope query to matrix fixtures: %v", err)
			}
			if err == nil {
				params.Set("query", query)
			}
			t.Logf("matrix_case id=%s comparison=%s known_deviation=%s", tc.ID, tc.Compare, tc.KnownDeviation)
			var operation string
			var operationBefore int64
			if tc.ExpectProxyOperation != "" {
				name, outcome, _ := strings.Cut(tc.ExpectProxyOperation, "/")
				operation = fmt.Sprintf(`loki_vl_proxy_internal_operation_total{operation=%q,outcome=%q} `, name, outcome)
				operationBefore = proxyMetricValue(t, querySemanticsProxy(t, tc, coldURL), operation)
			}
			proxyStatus, proxyBody, proxyResp, proxyHeaders := querySemanticsGET(t, querySemanticsProxy(t, tc, coldURL), tc.Endpoint, params, tenant)
			if operation != "" {
				if after := proxyMetricValue(t, querySemanticsProxy(t, tc, coldURL), operation); after <= operationBefore {
					t.Fatalf("the proxy did not take the route %s for %s (%s %d -> %d)", tc.ExpectProxyOperation, tc.ID, operation, operationBefore, after)
				}
			}
			lokiStatus, lokiBody, lokiResp, lokiHeaders := querySemanticsGET(t, lokiURL, tc.Endpoint, params, tenant)
			if _, control := sources[tc.ID]; control {
				for _, body := range []string{proxyBody, lokiBody} {
					if err := querySemanticsOneSource(body); err != nil {
						t.Fatal(err)
					}
				}
				if proxyStatus != http.StatusOK || lokiStatus != http.StatusOK {
					t.Fatal("positive source failed")
				}
				sourcePassed[tc.ID] = true
			}
			if tc.RequireEmptyResult {
				for _, body := range []string{proxyBody, lokiBody} {
					if err := querySemanticsEmptyMetric(body, tc.ExpectResultType); err != nil {
						t.Fatal(err)
					}
				}
			}
			if tc.Compare == "empty_label_list" {
				if lokiStatus != http.StatusOK || lokiBody != "{\"status\":\"success\"}\n" || proxyStatus != lokiStatus || proxyBody != lokiBody {
					t.Fatalf("empty label list: Loki %d %q, proxy %d %q", lokiStatus, lokiBody, proxyStatus, proxyBody)
				}
				return
			}
			if tc.Compare == "detected_field_sample" {
				querySemanticsStrictAnswers(t, tc, proxyStatus, lokiStatus, proxyBody, lokiBody, proxyResp, lokiResp, proxyHeaders, lokiHeaders)
				return
			}
			if tc.ExpectResultType != "streams" {
				t.Log("matrix_backend proxy")
				recordParserMatrixResponse(t, params, proxyStatus, []byte(proxyBody))
				t.Log("matrix_backend loki")
				recordParserMatrixResponse(t, params, lokiStatus, []byte(lokiBody))
			}

			if tc.Compare == "log_entries" || tc.Expectation == "client_error" && tc.Compare == "pipeline_error" {
				querySemanticsStrictAnswers(t, tc, proxyStatus, lokiStatus, proxyBody, lokiBody, proxyResp, lokiResp, proxyHeaders, lokiHeaders)
				return
			}
			switch tc.Expectation {
			case "success":
				if proxyStatus != http.StatusOK || lokiStatus != http.StatusOK {
					t.Fatalf("expected 200 from both backends, proxy=%d loki=%d proxyBody=%s lokiBody=%s", proxyStatus, lokiStatus, proxyBody, lokiBody)
				}
				if !checkStatus(proxyResp) || !checkStatus(lokiResp) {
					t.Fatalf("expected success payload from both backends, proxy=%v loki=%v", proxyResp, lokiResp)
				}

				proxyData := extractMap(proxyResp, "data")
				lokiData := extractMap(lokiResp, "data")
				if proxyData["resultType"] != lokiData["resultType"] {
					t.Fatalf("resultType mismatch for %s: proxy=%v loki=%v", tc.ID, proxyData["resultType"], lokiData["resultType"])
				}
				if tc.ExpectResultType != "" && proxyData["resultType"] != tc.ExpectResultType {
					t.Fatalf("unexpected resultType for %s: got=%v want=%s", tc.ID, proxyData["resultType"], tc.ExpectResultType)
				}

				switch tc.Compare {
				case "metric_points", "ordered_metric_points", "ranked_values":
					querySemanticsCompareMetricPoints(t, tc, proxyBody, lokiBody, proxyResp, lokiResp)
				case "series_count":
					proxyCount := querySemanticsResultCount(proxyResp)
					lokiCount := querySemanticsResultCount(lokiResp)
					if tc.RequireNonEmpty && (proxyCount == 0 || lokiCount == 0) {
						t.Fatalf("expected non-empty result series for %s, proxy=%d loki=%d", tc.ID, proxyCount, lokiCount)
					}
					if proxyCount != lokiCount {
						proxyKeys := querySemanticsMetricKeySet(proxyResp)
						lokiKeys := querySemanticsMetricKeySet(lokiResp)
						t.Fatalf("series-count mismatch for %s, proxy=%d loki=%d\n  proxy series: %v\n  loki  series: %v", tc.ID, proxyCount, lokiCount, proxyKeys, lokiKeys)
					}
				case "metric_keys":
					proxyKeys := querySemanticsMetricKeySet(proxyResp)
					lokiKeys := querySemanticsMetricKeySet(lokiResp)
					if tc.RequireNonEmpty && (len(proxyKeys) == 0 || len(lokiKeys) == 0) {
						t.Fatalf("expected non-empty metric key results for %s, proxy=%v loki=%v", tc.ID, proxyKeys, lokiKeys)
					}
					if len(proxyKeys) != len(lokiKeys) {
						t.Fatalf("metric-key cardinality mismatch for %s, proxy=%v loki=%v", tc.ID, proxyKeys, lokiKeys)
					}
					for i := range proxyKeys {
						if proxyKeys[i] != lokiKeys[i] {
							t.Fatalf("metric-key mismatch for %s, proxy=%v loki=%v", tc.ID, proxyKeys, lokiKeys)
						}
					}
				case "any_non_empty":
					// Verifies both backends return results without comparing cardinality.
					// Used for queries where VL groups by stream labels only (stats by
					// (_stream)) while Loki extracts JSON fields as additional label
					// dimensions — an inherent architectural difference, not a bug.
					proxyCount := querySemanticsResultCount(proxyResp)
					lokiCount := querySemanticsResultCount(lokiResp)
					if tc.RequireNonEmpty && (proxyCount == 0 || lokiCount == 0) {
						t.Fatalf("expected non-empty results for %s, proxy=%d loki=%d", tc.ID, proxyCount, lokiCount)
					}
				case "":
				default:
					t.Fatalf("unsupported comparison mode %q in case %q", tc.Compare, tc.ID)
				}

			case "client_error":
				if proxyStatus < 400 || proxyStatus >= 500 || lokiStatus < 400 || lokiStatus >= 500 {
					t.Fatalf("expected 4xx from both backends, proxy=%d loki=%d proxyBody=%s lokiBody=%s", proxyStatus, lokiStatus, proxyBody, lokiBody)
				}
				if proxyStatus != lokiStatus {
					t.Fatalf("expected matching 4xx status for %s, proxy=%d loki=%d proxyBody=%s lokiBody=%s", tc.ID, proxyStatus, lokiStatus, proxyBody, lokiBody)
				}
				proxyPayloadStatus := querySemanticsStatusString(proxyResp)
				lokiPayloadStatus := querySemanticsStatusString(lokiResp)
				if proxyPayloadStatus != "" && lokiPayloadStatus != "" && proxyPayloadStatus != lokiPayloadStatus {
					t.Fatalf("expected matching payload status for %s, proxy=%q loki=%q proxyBody=%s lokiBody=%s", tc.ID, querySemanticsStatusString(proxyResp), querySemanticsStatusString(lokiResp), proxyBody, lokiBody)
				}
				proxyErrorType := querySemanticsErrorType(proxyResp)
				lokiErrorType := querySemanticsErrorType(lokiResp)
				if proxyErrorType != "" && lokiErrorType != "" && proxyErrorType != lokiErrorType {
					t.Fatalf("expected matching errorType for %s, proxy=%q loki=%q proxyBody=%s lokiBody=%s", tc.ID, querySemanticsErrorType(proxyResp), querySemanticsErrorType(lokiResp), proxyBody, lokiBody)
				}
			case "server_error":
				if proxyStatus < 500 || proxyStatus >= 600 || lokiStatus < 500 || lokiStatus >= 600 {
					t.Fatalf("expected 5xx from both backends, proxy=%d loki=%d proxyBody=%s lokiBody=%s", proxyStatus, lokiStatus, proxyBody, lokiBody)
				}
				if proxyStatus != lokiStatus {
					t.Fatalf("expected matching 5xx status for %s, proxy=%d loki=%d proxyBody=%s lokiBody=%s", tc.ID, proxyStatus, lokiStatus, proxyBody, lokiBody)
				}
			}
		})
	}
}
