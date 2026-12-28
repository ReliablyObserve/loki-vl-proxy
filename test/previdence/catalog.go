package main

import (
	"context"
	"crypto/sha1" // #nosec G505 -- Git's object id of a file, not a signature
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

type queryMatrix struct {
	Cases []struct {
		ID          string `json:"id"`
		Expectation string `json:"expectation"`
		Compare     string `json:"compare"`
	} `json:"cases"`
	Performance []struct {
		ID     string `json:"id"`
		CaseID string `json:"case_id"`
		Query  string `json:"query"`
	} `json:"performance_cases"`
}

type queryOperations struct {
	Paths []struct {
		Depth int      `json:"depth"`
		Cases []string `json:"matrix_cases"`
	} `json:"depth_paths"`
	Operations []struct {
		Cases []string `json:"cases"`
	} `json:"operations"`
}

// queryCatalog counts the declared query cases of a commit from its two versioned JSON files, which are read as data.
func queryCatalog(ctx context.Context, api github, commit string) (*object, error) {
	if !logCommit.MatchString(commit) {
		return nil, fail("format", "the catalog's commit is not a commit id")
	}
	var matrix queryMatrix
	var operations queryOperations
	for name, into := range map[string]any{"query-semantics-matrix.json": &matrix, "query-semantics-operations.json": &operations} {
		data, err := repositoryFile(ctx, api, "test/e2e-compat/"+name, commit)
		if err != nil {
			return nil, err
		}
		if !utf8.Valid(data) || json.Unmarshal(data, into) != nil {
			return nil, fail("format", "%s is malformed", name)
		}
	}
	counts, ok := matrix.count(&operations)
	if !ok {
		return nil, fail("format", "the query catalog is inconsistent")
	}
	out := newObject()
	out.set("state", "available")
	for name, n := range counts {
		out.set(name, json.Number(strconv.Itoa(n)))
	}
	return out, nil
}

func repositoryFile(ctx context.Context, api github, name, commit string) ([]byte, error) {
	var file struct {
		Type, Encoding, Content, SHA string
		Size                         int
	}
	if err := call(ctx, api, "contents/"+name+"?ref="+commit, &file); err != nil {
		return nil, err
	}
	data, err := base64.StdEncoding.DecodeString(strings.NewReplacer("\n", "", "\r", "").Replace(file.Content))
	id := sha1.New() // #nosec G401 -- Git's object id of a file, not a signature
	id.Write([]byte("blob " + strconv.Itoa(len(data)) + "\x00"))
	id.Write(data)
	if err != nil || file.Type != "file" || file.Encoding != "base64" || file.Size < 1 || file.Size > mib || len(data) != file.Size ||
		hex.EncodeToString(id.Sum(nil)) != file.SHA {
		return nil, fail("format", "a catalog file differs from its Git object")
	}
	return data, nil
}

func (m *queryMatrix) count(o *queryOperations) (map[string]int, bool) {
	known, used := map[string]bool{}, map[string]bool{}
	n := map[string]int{"cases": len(m.Cases), "operations": len(o.Operations), "performance_cases": len(m.Performance),
		"depth_paths": len(o.Paths), "performance_shared": 0, "exact_metric_points": 0, "exact_log_entries": 0,
		"ranked_step_values": 0, "client_errors": 0, "server_errors": 0}
	compare := map[string]string{"metric_points": "exact_metric_points", "log_entries": "exact_log_entries", "ranked_values": "ranked_step_values"}
	for _, c := range m.Cases {
		if c.ID == "" || known[c.ID] {
			return nil, false
		}
		known[c.ID] = true
		switch c.Expectation {
		case "success":
			if name, ok := compare[c.Compare]; ok {
				n[name]++
			}
		case "client_error", "server_error":
			n[c.Expectation+"s"]++
		}
	}
	unknown := func(id string) bool { return !known[id] }
	for _, op := range o.Operations {
		for _, id := range op.Cases {
			used[id] = true
		}
		if slices.ContainsFunc(op.Cases, unknown) {
			return nil, false
		}
	}
	perf := map[string]bool{}
	for _, p := range m.Performance {
		if p.ID == "" || perf[p.ID] || (p.CaseID == "") == (p.Query == "") || p.CaseID != "" && !known[p.CaseID] {
			return nil, false
		}
		perf[p.ID] = true
		if p.CaseID != "" {
			n["performance_shared"]++
		}
	}
	n["performance_unshared"] = len(m.Performance) - n["performance_shared"]
	for _, p := range o.Paths {
		if p.Depth < 1 || p.Depth > 3 || slices.ContainsFunc(p.Cases, unknown) {
			return nil, false
		}
	}
	return n, len(known) > 0 && len(used) == len(known) && len(o.Paths) > 0
}
