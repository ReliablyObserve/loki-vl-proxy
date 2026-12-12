package proxy

import (
	"bytes"
	"context"
	"sync"
)

// binaryReadMemo is the last VictoriaLogs instant stats read (proxyStatsQuery) of one binary expression's evaluation.
// The operands of a binary expression are evaluated one after the other through the handlers, and two of them often
// read the same stats: an
// operand the template evaluator answers reads the series of its prefix (templateSeriesMetric), which is the other
// operand when it is the prefix's own metric, and an operand repeated on both sides reads its stats twice. The
// coalescer joins only reads in flight together, so the second read was a second VictoriaLogs call over the same
// window. The memo answers it with the first read's body: the same request, the same coalescing key (path, query,
// window, tenant scope), read moments apart, so the same rows.
//
// A range query's operands share their reads through the extent cache instead. Memory is bounded by construction:
// one body, the last stats read of the evaluation, which the buffered-body bound (vlPostCoalesced) already bounds;
// the request holds it only while its binary evaluation runs. Only a 200 is kept, and each reader gets its own copy,
// so a reader that edits its body in place changes no other's.
type binaryReadMemo struct {
	mu   sync.Mutex
	key  string
	body []byte
}

// binaryReadMemoFrom is the memo of ctx's binary evaluation, nil outside one.
func binaryReadMemoFrom(ctx context.Context) *binaryReadMemo {
	state, _ := ctx.Value(binaryEvaluationKey{}).(binaryEvaluationState)
	return state.reads
}

// get is the body of the read under key, when it is the last one kept.
func (m *binaryReadMemo) get(key string) ([]byte, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.body == nil || m.key != key {
		return nil, false
	}
	return bytes.Clone(m.body), true
}

// put keeps body as the read under key, in place of the one before.
func (m *binaryReadMemo) put(key string, body []byte) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.key, m.body = key, bytes.Clone(body)
}
