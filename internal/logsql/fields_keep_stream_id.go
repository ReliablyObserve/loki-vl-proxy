package logsql

import (
	"slices"
	"strings"
)

// FieldsKeepStreamID is query with every fields pipe that keeps _stream but not _stream_id told to keep _stream_id
// after it, the rest of the text as written. A keep stage lowers to such a pipe (the row's time, line and stream,
// then the kept names); a read that must find its rows again as stored (by _stream_id) needs the id past it. ok is
// false, and query is returned as it is, when the query does not parse or holds no such pipe.
func FieldsKeepStreamID(query string) (string, bool) {
	q, err := Parse(query)
	if err != nil {
		return query, false
	}
	var pipes []int
	if !textScan(query, func(i, depth int) bool {
		if query[i] == '|' && depth == 0 {
			pipes = append(pipes, i)
		}
		return true
	}) || len(pipes) != len(q.Pipes) {
		return query, false
	}
	var b strings.Builder
	from, changed := 0, false
	want := slices.Clone(q.Pipes)
	for i, p := range q.Pipes {
		f, ok := p.(PipeFields)
		if !ok {
			continue
		}
		at := slices.Index(f.Labels, "_stream")
		if at < 0 || slices.Contains(f.Labels, "_stream_id") {
			continue
		}
		labels := slices.Insert(slices.Clone(f.Labels), at+1, "_stream_id")
		want[i] = PipeFields{Labels: labels}
		hi := len(query)
		if i+1 < len(pipes) {
			hi = pipes[i+1]
		}
		for hi > pipes[i] && strings.ContainsRune(" \t\n\r", rune(query[hi-1])) {
			hi--
		}
		b.WriteString(query[from:pipes[i]])
		b.WriteString(want[i].(PipeFields).String())
		from, changed = hi, true
	}
	if !changed {
		return query, false
	}
	b.WriteString(query[from:])
	out := b.String()
	// Each rewritten pipe must read back as the fields it was given and every other pipe as before.
	back, err := Parse(out)
	if err != nil || len(back.Pipes) != len(want) {
		return query, false
	}
	for i := range want {
		if back.Pipes[i].String() != want[i].String() {
			return query, false
		}
	}
	return out, true
}
