package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// recorded answers as GitHub did: from testdata, or from a directory with one file per request.
type recorded struct {
	answers map[string]answer
	dir     string
	sent    []string
	body    string
	seen    []string
}

// answer is a status other than 200, a JSON document, a text or the members of a ZIP archive.
type answer struct {
	Status int               `json:"status"`
	JSON   json.RawMessage   `json:"json"`
	Text   *string           `json:"text"`
	Zip    map[string]string `json:"zip"`
	raw    []byte
}

func (r *recorded) repository() string { return "ReliablyObserve/loki-vl-proxy" }

func (r *recorded) get(_ context.Context, path string) ([]byte, error) {
	r.seen = append(r.seen, path)
	if r.dir != "" {
		sum := sha256.Sum256([]byte(path))
		data, err := os.ReadFile(filepath.Join(r.dir, hex.EncodeToString(sum[:16])))
		if err != nil {
			return nil, &statusError{404}
		}
		return data, nil
	}
	a, ok := r.answers[path]
	switch {
	case !ok:
		return nil, &statusError{404}
	case a.Status != 0:
		return nil, &statusError{a.Status}
	case a.raw != nil:
		return a.raw, nil
	case a.Zip != nil:
		return archive(a.Zip), nil
	case a.Text != nil:
		return []byte(*a.Text), nil
	}
	return a.JSON, nil
}

func (r *recorded) send(_ context.Context, method, path string, body any) error {
	r.sent = append(r.sent, method+" "+path)
	r.body = body.(map[string]string)["body"]
	return nil
}

func archive(members map[string]string) []byte {
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	names := make([]string, 0, len(members))
	for name := range members {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		f, err := w.Create(name)
		if err == nil {
			_, err = io.WriteString(f, members[name])
		}
		if err != nil {
			panic(err)
		}
	}
	if err := w.Close(); err != nil {
		panic(err)
	}
	return b.Bytes()
}

func load(t *testing.T, name string) *recorded {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	r := &recorded{}
	if err := json.Unmarshal(data, &r.answers); err != nil {
		t.Fatal(err)
	}
	return r
}

// reportOf runs the command without writing a comment.
func reportOf(t *testing.T, api github, number int) (string, *evidence) {
	t.Helper()
	pr := &pullRequest{Number: number}
	path := "pulls/" + text(number)
	if err := call(t.Context(), api, path, pr); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "report.md")
	e, _, err := publish(t.Context(), options{api: api, out: out, dry: true, log: io.Discard}, pr)
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	return string(body), e
}

// The reports of scripts/ci/pr_evidence.py, the Python this command replaces for the comment, for the same answers of
// GitHub: shortened artifacts of a pull request with every kind of evidence, one of tests alone, and one with
// failures, stale artifacts, a second attempt and text that wants to be markup.
func TestMatchesTheScriptsRecordedReports(t *testing.T) {
	for _, name := range []string{"every-source", "tests-only", "failures"} {
		t.Run(name, func(t *testing.T) {
			want, err := os.ReadFile(filepath.Join("testdata", name+".md"))
			if err != nil {
				t.Fatal(err)
			}
			got, e := reportOf(t, load(t, name), 1)
			for _, u := range e.Unread {
				t.Error("unread:", u)
			}
			same(t, got, string(want))
		})
	}
}

// PREVIDENCE_REPLAY names a directory with cas/<pull request>/<digest of the request> and py/<pull request>.md: whole
// recorded pull requests, too large for the repository.
func TestMatchesTheScriptOnWholePullRequests(t *testing.T) {
	root := os.Getenv("PREVIDENCE_REPLAY")
	reports, _ := filepath.Glob(filepath.Join(root, "py", "*.md"))
	for _, path := range reports {
		id := strings.TrimSuffix(filepath.Base(path), ".md")
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		number, err := json.Number(id).Int64()
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		got, e := reportOf(t, &recorded{dir: filepath.Join(root, "cas", id)}, int(number))
		if slices.ContainsFunc(e.Unread, func(u unread) bool { return u.Kind == expired }) {
			t.Logf("%s: recorded after GitHub had deleted evidence, which the script does not say", id)
			ci := e.source("ci") // compare the rest
			e.Unread, ci.Note = nil, strings.TrimSpace(strings.Replace(ci.Note, unreadNote, "", 1))
			got = render(e)
		}
		t.Logf("%s: %d characters in %v, unread %v", id, commentLength(got), time.Since(start).Round(time.Millisecond), e.Unread)
		same(t, got, string(want))
	}
}

func same(t *testing.T, got, want string) {
	t.Helper()
	if got == want {
		return
	}
	a, b := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := range max(len(a), len(b)) {
		x, y := "(end)", "(end)"
		if i < len(a) {
			x = a[i]
		}
		if i < len(b) {
			y = b[i]
		}
		if x != y {
			t.Errorf("line %d:\n got %.600q\nwant %.600q", i+1, x, y)
			return
		}
	}
}
