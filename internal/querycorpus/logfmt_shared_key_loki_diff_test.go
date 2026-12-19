package querycorpus_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// A logfmt list that names one key both plain and under an alias (`| logfmt d="duration_ms", duration_ms`). Loki gives
// the key's value to one of the two names, chosen anew for every line, and writes the other name empty: the same
// request over the same data answers differently from one Loki run to the next (sharedKeyEvidencePath, three runs of
// Loki's engine). No answer equals Loki's on every run, so the proxy answers one Loki can give: the name listed first
// on every line. That outcome is Loki's own answer to the list where every later name sharing the key reads a key no
// line holds (sharedKeyFirstOutcome), recorded from Loki's engine over the same data and requests.
//
//   - Data: the metric differential's generator (buildMetricFixture) over the payment fixture of the extraction-list
//     error differential: per unwrapped label one json and one logfmt line per value, the last one a value the
//     conversion rejects (abc); the lines of a query unwrapping the alias hold the key `duration_ms`.
//   - Queries: both orders of the list, unwrapping either name, at the root and under parser hints (a grouping of the
//     range function or of the aggregation around it), with and without the rejected value.
//   - Requests: the metric differential's four, with the plan's lowering on and off; VictoriaLogs v1.56 and v1.49.
//
// Each run equals the first-name outcome: the data of a 200, and the status, Content-Type and every byte of the body
// of an error (its series included). The paired comparison with Loki's answer to the query itself is logged apart.
// The answers are recorded (sharedKeyAnswersPath; LVP_RUN_ORACLES=1 records them again).

const (
	sharedKeyAnswersPath  = "testdata/logfmt-shared-key-loki-diff.jsonl.gz"
	sharedKeyEvidencePath = "testdata/logfmt-shared-key-loki-nondeterminism.json"
	// sharedKeyAbsent is a key no line of the fixture holds.
	sharedKeyAbsent = "lvp_absent_key"
)

var sharedKeyQueries = []string{
	`max_over_time({app="api-gateway"} | logfmt d="duration_ms", duration_ms | unwrap d [5m])`,
	`max_over_time({app="api-gateway"} | logfmt d="duration_ms", duration_ms | unwrap duration_ms [5m])`,
	`max_over_time({app="api-gateway"} | logfmt duration_ms, d="duration_ms" | unwrap d [5m])`,
	`max_over_time({app="api-gateway"} | logfmt duration_ms, d="duration_ms" | unwrap duration_ms [5m])`,
	`sum by (cluster) (max_over_time({app="api-gateway"} | logfmt d="duration_ms", duration_ms | unwrap d [5m]))`,
	`sum by (cluster) (max_over_time({app="api-gateway"} != "abc" | logfmt duration_ms, d="duration_ms" | unwrap d [5m]))`,
	`max_over_time({app="api-gateway"} != "abc" | logfmt d="duration_ms", duration_ms | unwrap d [5m]) by (duration_ms)`,
	`max_over_time({app="api-gateway"} != "abc" | logfmt duration_ms, d="duration_ms" | unwrap duration_ms [5m]) by (d)`,
	`sum by (d) (max_over_time({app="api-gateway"} != "abc" | logfmt duration_ms, d="duration_ms" | unwrap duration_ms [5m]))`,
}

// sharedKeyFirstOutcome is q with the later name of its shared key reading sharedKeyAbsent: Loki's answer to it is
// Loki's answer to q on a run where every line gives the key to the name listed first.
func sharedKeyFirstOutcome(q string) string {
	r := strings.NewReplacer(
		`logfmt d="duration_ms", duration_ms |`, `logfmt d="duration_ms", duration_ms="`+sharedKeyAbsent+`" |`,
		`logfmt duration_ms, d="duration_ms" |`, `logfmt duration_ms, d="`+sharedKeyAbsent+`" |`)
	return r.Replace(q)
}

// sharedKeyRows are the rows of the queries and of their first-name outcomes, over the same data and requests.
func sharedKeyRows(t *testing.T) (queries, outcomes []metricQuery) {
	t.Helper()
	keys := map[string][2]string{}
	var firsts []string
	for _, q := range sharedKeyQueries {
		if strings.Contains(q, "| unwrap d ") {
			keys[q] = [2]string{"d", "duration_ms"}
		}
		first := sharedKeyFirstOutcome(q)
		if first == q {
			t.Fatalf("%s: no shared key to rewrite", q)
		}
		firsts = append(firsts, first)
	}
	queries = errorDifferentialRows(t, sharedKeyQueries, nil, keys)
	outcomes = errorDifferentialRows(t, firsts, nil, nil)
	for i := range outcomes {
		outcomes[i].fix = queries[i].fix
	}
	return queries, outcomes
}

// TestSharedListedKeyIsAnAnswerLokiGives replays the recorded answers through the handlers: every request, with the
// lowering on and off, answers what Loki answers on a run where every line gives the shared key to the name listed
// first.
//
// conformance: semantics/logfmt-shared-key-name-nondeterministic
func TestSharedListedKeyIsAnAnswerLokiGives(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries, outcomes := sharedKeyRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordSharedKeyAnswers(t, queries, outcomes)
	}
	reference := map[string]string{}
	for i, mq := range queries {
		reference[mq.q] = outcomes[i].q
	}
	errors, values := checkErrorDifferentialAgainst(t, sharedKeyAnswersPath, queries, nil, reference)
	t.Logf("%d error answers (to the byte) and %d answers with values equal Loki's first-name outcome", errors, values)
	if errors == 0 || values == 0 {
		t.Fatalf("%d error answers and %d answers with values compared, want both", errors, values)
	}
	// The paired comparison with Loki's answer to each query itself, one recorded run: shown, not held (it varies).
	answers := readMetricAnswersFrom(t, sharedKeyAnswersPath)
	same, differ := 0, 0
	for _, mq := range queries {
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki := answers[mq.q].Loki[mr.kind]
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				w := loki.HTTP
				if len(compareMetric(loki, run).classes) == 0 && (loki.Status == 200 ||
					w != nil && run.status == w.Status && run.header.Get("Content-Type") == w.ContentType && run.body == w.Body) {
					same++
				} else {
					differ++
				}
			}
		}
	}
	t.Logf("paired with Loki's recorded answer to the query itself: %d runs equal, %d differ", same, differ)
}

// recordSharedKeyAnswers records the queries and their first-name outcomes (recordMetricAnswers), with Loki's first
// failing step and its random choices recorded for the outcomes only: they are what a run is held to, and the queries
// themselves answer anew on every run of Loki (the shared key goes to either name, per line), so no first failing step
// holds over identical requests of theirs.
func recordSharedKeyAnswers(t *testing.T, queries, outcomes []metricQuery) {
	t.Helper()
	all := append(append([]metricQuery{}, queries...), outcomes...)
	recs := append(recordLokiAnswers(t, queries, noLokiChoices), recordLokiAnswers(t, outcomes, allLokiChoices)...)
	recordVLAnswers(t, sharedKeyAnswersPath, all, recs)
	if os.Getenv("LVP_LOKI_DIFF_CHECK") == "1" {
		checkLiveMetricAnswers(t, sharedKeyAnswersPath, all, recs)
		return
	}
	committed := map[string]*metricRecord{}
	if _, err := os.Stat(sharedKeyAnswersPath); err == nil {
		committed = readMetricAnswersFrom(t, sharedKeyAnswersPath)
	}
	fresh := map[string]*metricRecord{}
	for _, r := range recs {
		fresh[r.Q] = r
	}
	writeKeptMetricAnswers(t, sharedKeyAnswersPath, all, fresh, committed)
}

// sharedKeyEvidence is Loki's answers to the queries over several runs of its engine: per query, the inputs hash of
// its row and, per request kind, the status and the SHA-256 of the answer's bytes, one per run.
type sharedKeyEvidence struct {
	Runs    int `json:"runs"`
	Queries []struct {
		Q       string              `json:"q"`
		Inputs  string              `json:"inputs"`
		Answers map[string][]string `json:"answers"`
	} `json:"queries"`
}

// sharedKeyAnswerDigest is the status and the SHA-256 of a Loki answer's bytes (the data of a 200, the HTTP body of
// an error).
func sharedKeyAnswerDigest(status int, body []byte, http *oraclerun.EngineHTTPAnswer, errText string) string {
	b := body
	if status != 200 {
		b = []byte(errText)
		if http != nil {
			b = []byte(http.Body)
		}
	}
	sum := sha256.Sum256(b)
	return strconv.Itoa(status) + ":" + hex.EncodeToString(sum[:])
}

// TestLokiSharedListedKeyAnswersVary holds the evidence that Loki's answer to these queries is not one answer: over the
// recorded runs of Loki's engine on the same data and requests, answers differ in their bytes and in their status. A
// request kind asked with the lowering on and off is two requests to Loki, so one run holds two answers of each.
// LVP_RUN_ORACLES=1 LVP_SHARED_KEY_EVIDENCE=1 records the runs again.
//
// conformance: semantics/logfmt-shared-key-name-nondeterministic
func TestLokiSharedListedKeyAnswersVary(t *testing.T) {
	queries, _ := sharedKeyRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" && os.Getenv("LVP_SHARED_KEY_EVIDENCE") == "1" {
		recordSharedKeyEvidence(t, queries, 3)
	}
	raw, err := os.ReadFile(sharedKeyEvidencePath)
	if err != nil {
		t.Fatalf("%v: LVP_RUN_ORACLES=1 LVP_SHARED_KEY_EVIDENCE=1 records it", err)
	}
	var ev sharedKeyEvidence
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	inputs := map[string]string{}
	for _, mq := range queries {
		inputs[mq.q] = mq.inputsHash()
	}
	sets, varying, flipping := 0, 0, 0
	for _, q := range ev.Queries {
		if inputs[q.Q] == "" || inputs[q.Q] != q.Inputs {
			t.Fatalf("the evidence of %s is stale: record it again", q.Q)
		}
		for kind, runs := range q.Answers {
			if len(runs) != ev.Runs || ev.Runs < 2 {
				t.Fatalf("%s %s: %d answers, want %d runs of at least 2", q.Q, kind, len(runs), ev.Runs)
			}
			sets++
			bodies, statuses := map[string]bool{}, map[string]bool{}
			for _, a := range runs {
				bodies[a] = true
				statuses[strings.SplitN(a, ":", 2)[0]] = true
			}
			if len(bodies) > 1 {
				varying++
			}
			if len(statuses) > 1 {
				flipping++
			}
		}
	}
	if len(ev.Queries) != len(queries) {
		t.Fatalf("evidence of %d queries, want %d", len(ev.Queries), len(queries))
	}
	t.Logf("%d answer sets of %d runs: %d differ in their bytes, %d in their status", sets, ev.Runs, varying, flipping)
	if varying == 0 || flipping == 0 {
		t.Fatalf("Loki answered alike on every run (%d differ in bytes, %d in status): the shape may be deterministic now", varying, flipping)
	}
}

// recordSharedKeyEvidence runs Loki's engine runs times over the rows and writes their answers' digests.
func recordSharedKeyEvidence(t *testing.T, queries []metricQuery, runs int) {
	t.Helper()
	sets := make([]oraclerun.EngineDataSet, len(queries))
	for i, mq := range queries {
		sets[i].Streams = mq.fix.lokiStreams()
		sets[i].MaxSeries = mq.maxSeries
		sets[i].IngestNames = mq.fix.IngestNames
		for _, r := range mq.reqs {
			sets[i].Requests = append(sets[i].Requests, oraclerun.EngineRequest{ID: strconv.Itoa(i) + "/" + r.kind, Instant: r.instant, Form: r.form.Encode()})
		}
	}
	var ev sharedKeyEvidence
	ev.Runs = runs
	ev.Queries = make([]struct {
		Q       string              `json:"q"`
		Inputs  string              `json:"inputs"`
		Answers map[string][]string `json:"answers"`
	}, len(queries))
	for i, mq := range queries {
		ev.Queries[i].Q, ev.Queries[i].Inputs, ev.Queries[i].Answers = mq.q, mq.inputsHash(), map[string][]string{}
	}
	for run := 0; run < runs; run++ {
		loki, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), sets)
		if err != nil {
			t.Fatal(err)
		}
		for i, mq := range queries {
			for _, r := range mq.reqs {
				a := loki[strconv.Itoa(i)+"/"+r.kind]
				ev.Queries[i].Answers[r.kind] = append(ev.Queries[i].Answers[r.kind], sharedKeyAnswerDigest(a.Status, a.Body, a.HTTP, a.Error))
			}
		}
	}
	out, err := json.MarshalIndent(ev, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sharedKeyEvidencePath, append(out, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}
