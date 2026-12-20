package proxy

import (
	"context"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// Tag the initiating operation, so a count probe or retry is attributed
// to its owner even while sibling reads run on the same request.
type vlOperation uint8
type readOperationKey struct{}

const (
	opOther vlOperation = iota
	opRaw
	opStats
	opMetadata
	opDirect
	opInventory
	opWarm
	vlOperationCount
)

var operationNames = [vlOperationCount]string{"other", "raw", "stats", "metadata", "listing_direct", "listing_inventory", "listing_warm"}

type operationWork struct {
	calls, errors int
	bytes         int64
	duration      time.Duration
}

func (p *Proxy) withReadOperation(ctx context.Context, op vlOperation) context.Context {
	if !p.enableQueryAnalytics || getRequestTelemetry(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, readOperationKey{}, op)
}

func readOperation(ctx context.Context, kind string) vlOperation {
	if op, ok := ctx.Value(readOperationKey{}).(vlOperation); ok && op < vlOperationCount {
		return op
	}
	switch kind {
	case "raw":
		return opRaw
	case "stats":
		return opStats
	case "metadata":
		return opMetadata
	default:
		return opOther
	}
}

// A single operation can use the existing transport totals. Split them only
// when a different operation starts. In-flight bodies carry their own operation
// and check for the split under the same request lock at completion.
func (a *vlActual) beginOperation(op vlOperation) {
	if a.calls == 0 {
		a.first = op
	}
	if a.operations == nil {
		if a.first == op {
			return
		}
		a.operations = new([vlOperationCount]operationWork)
		a.operations[a.first] = a.singleOperation()
	}
	a.operations[op].calls++
}

func (a *vlActual) singleOperation() operationWork {
	return operationWork{calls: a.calls, errors: a.errors, bytes: a.bytes, duration: a.dur}
}

func (w operationWork) snapshot(op vlOperation) metrics.OperationCost {
	return metrics.OperationCost{Operation: operationNames[op], Calls: w.calls, Errors: w.errors, Bytes: w.bytes, DurationUS: w.duration.Microseconds()}
}

func (a *vlActual) operationCosts() []metrics.OperationCost {
	if a.calls == 0 {
		return nil
	}
	if a.operations == nil {
		return []metrics.OperationCost{a.singleOperation().snapshot(a.first)}
	}
	count := 0
	for i := range a.operations {
		if a.operations[i].calls > 0 {
			count++
		}
	}
	rows := make([]metrics.OperationCost, 0, count)
	for i, w := range a.operations {
		if w.calls > 0 {
			rows = append(rows, w.snapshot(vlOperation(i)))
		}
	}
	return rows
}
