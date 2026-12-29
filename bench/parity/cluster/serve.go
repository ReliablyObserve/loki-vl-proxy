package cluster

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
)

// Serve answers the Python adapter (bench/parity/cluster.py) until stdin closes: one JSON request per line,
// {"op": ..., ...}, one JSON answer per line, {"result": ...} or {"error": "..."}. The ops are the functions run.py,
// corpus.py and the sweep tests call:
//
//	shape {"query"}                     Shape
//	error_template {"text"}             ErrorTemplate (of Python's str() of text)
//	signature_of {"row"}                SignatureOf
//	cluster {"rows"}                    Clusters, as clusters.json holds them
//	summary {"rows"}                    Summary
//	markdown {"clusters", "stats", "health", "top"}   Markdown
func Serve(r io.Reader, w io.Writer) error {
	in := bufio.NewReaderSize(r, 1<<20)
	out := bufio.NewWriter(w)
	for {
		line, err := in.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			result, opErr := answer(line)
			reply := map[string]any{"result": result}
			if opErr != nil {
				reply = map[string]any{"error": opErr.Error()}
			}
			if _, werr := out.WriteString(pyJSON(reply) + "\n"); werr != nil {
				return werr
			}
			if werr := out.Flush(); werr != nil {
				return werr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func answer(line []byte) (result any, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%v", p)
		}
	}()
	v, err := Decode(line)
	if err != nil {
		return nil, err
	}
	req, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("a request is a JSON object")
	}
	switch op := pyStr(req["op"]); op {
	case "shape":
		q, _ := req["query"].(string)
		return Shape(q), nil
	case "error_template":
		return ErrorTemplate(pyStr(req["text"])), nil
	case "signature_of":
		row, _ := req["row"].(map[string]any)
		return SignatureOf(row), nil
	case "cluster":
		return List(Clusters(rowsOf(req["rows"]))), nil
	case "summary":
		return Summary(rowsOf(req["rows"]))
	case "markdown":
		clusters, _ := req["clusters"].([]any)
		stats, _ := req["stats"].(map[string]any)
		top := 40
		if n, ok := req["top"]; ok {
			if _, err := fmt.Sscan(pyStr(n), &top); err != nil {
				return nil, fmt.Errorf("top: %w", err)
			}
		}
		return Markdown(clusters, stats, req["health"], top), nil
	default:
		return nil, fmt.Errorf("unknown op %q", op)
	}
}

func rowsOf(v any) []Row {
	list, _ := v.([]any)
	rows := make([]Row, 0, len(list))
	for _, r := range list {
		if m, ok := r.(map[string]any); ok {
			rows = append(rows, m)
		}
	}
	return rows
}
