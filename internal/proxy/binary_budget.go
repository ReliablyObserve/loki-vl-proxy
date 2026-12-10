package proxy

import (
	"context"
	"errors"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
)

// Children execute sequentially and share these aggregate work limits.
type binaryExecutionBudget struct {
	bytes         int
	arrays        int
	outputLabels  int
	outputSamples int
	// outputSamplesLimit is -binary-metric-max-output-samples for the request, for the answer's log line.
	outputSamplesLimit int
}

// binaryBudgetError is a binary expression over one of the evaluation
// budgets an operator sets (-binary-metric-max-arrays,
// -binary-metric-max-operand-bytes): 400 bad_data, as Loki
// answers a query over one of its limits.
type binaryBudgetError struct {
	flag string
}

func (e *binaryBudgetError) Error() string {
	return "binary expression exceeds its evaluation budget; narrow the query or increase " + e.flag
}

func isBinaryBudgetError(err error) bool {
	var budgetErr *binaryBudgetError
	return errors.As(err, &budgetErr)
}

// binaryEvaluationContext gives ctx the request's binary evaluation state: the operand evaluations left
// (-binary-metric-max-evaluations), the nesting depth bound (-binary-metric-max-depth) and the shared budget, whose
// output samples are -binary-metric-max-output-samples. The bounds are resolved once here, so the per-sample checks
// compare integers.
func binaryEvaluationContext(ctx context.Context) context.Context {
	state, _ := ctx.Value(binaryEvaluationKey{}).(binaryEvaluationState)
	if state.remaining != nil && state.budget != nil && state.reads != nil {
		return ctx
	}
	if state.reads == nil {
		state.reads = &binaryReadMemo{}
	}
	limits := executionLimitsFrom(ctx)
	if state.remaining == nil {
		remaining := limits.BinaryEvaluations
		state.remaining = &remaining
		state.maxDepth = limits.BinaryDepth
	}
	if state.budget == nil {
		state.budget = &binaryExecutionBudget{bytes: limits.BinaryOperandBytes, arrays: limits.BinaryArrays, outputLabels: limits.BufferedBackendBodyBytes, outputSamples: limits.BinaryOutputSamples, outputSamplesLimit: limits.BinaryOutputSamples}
	}
	return context.WithValue(ctx, binaryEvaluationKey{}, state)
}

func checkBinaryOutputSample(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return binaryOutputBudget(ctx).takeOutputSample()
}

// binaryOutputBudget is the request's binary budget (binaryEvaluationContext), read once by a loop that takes a
// sample a point (takeOutputSample) instead of walking the context chain a point.
func binaryOutputBudget(ctx context.Context) *binaryExecutionBudget {
	return ctx.Value(binaryEvaluationKey{}).(binaryEvaluationState).budget
}

// takeOutputSample takes one sample of the answer's -binary-metric-max-output-samples budget.
func (b *binaryExecutionBudget) takeOutputSample() error {
	if b.outputSamples <= 0 {
		return binaryOutputSamplesExceeded(b, 1)
	}
	b.outputSamples--
	return nil
}

// binaryOutputSamplesExceeded is the answer to want more samples than the budget has left.
func binaryOutputSamplesExceeded(budget *binaryExecutionBudget, want int) error {
	limit := int64(budget.outputSamplesLimit)
	return limitExceeded(limitspec.BinaryOutputSamples, limit, limit-int64(budget.outputSamples)+int64(want))
}

// Count array allocations before JSON unmarshalling. Every sample needs an
// array; matrix series add one more. Counting both conservatively bounds all
// sample/series allocations across nested operands without first allocating
// the decoded response. Brackets inside label/value strings do not count.
func checkBinaryDecodeBudget(ctx context.Context, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if limit := executionLimitsFrom(ctx).BufferedBackendBodyBytes; len(body) > limit {
		return newBufferLimitError(flagBackendMaxBufferedResponseBytes, int64(len(body)), int64(limit), causeBinaryOperand)
	}
	state, _ := ctx.Value(binaryEvaluationKey{}).(binaryEvaluationState)
	budget := state.budget
	if budget == nil {
		budget = &binaryExecutionBudget{arrays: executionLimitsFrom(ctx).BinaryArrays}
	}
	quoted, escaped := false, false
	for i, c := range body {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if quoted {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				quoted = false
			}
			continue
		}
		if c == '"' {
			quoted = true
			continue
		}
		if c == '[' {
			if budget.arrays <= 0 {
				return newBinaryBudgetError(flagBinaryMetricMaxArrays)
			}
			budget.arrays--
		}
	}
	return ctx.Err()
}

// minSampleBytes is the shortest sample a Loki answer can hold: `[0,""]`.
const minSampleBytes = 6

// operandSamplesOver counts the samples of a Loki metric answer (each array in a series' "values", and a series'
// "value") and reports whether they are more than limit; samples is the count when it stopped, at most limit+1. An
// answer too short to hold more than limit samples is not read.
func operandSamplesOver(body []byte, limit int64) (samples int64, over bool) {
	if limit <= 0 || int64(len(body)) < minSampleBytes*(limit+1) {
		return 0, false
	}
	// kinds holds the open containers: '{', '[', or 'v' for the array of a "values" key.
	kinds := make([]byte, 0, 32)
	quoted, escaped := false, false
	strStart, strEnd := -1, -1 // the last string read, a key once a ':' follows it
	keyStart, keyEnd := 0, 0   // the key of the value being read; empty when none
	isKey := func(name string) bool { return string(body[keyStart:keyEnd]) == name }
	for i, c := range body {
		if quoted {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				quoted, strEnd = false, i
			}
			continue
		}
		switch c {
		case '"':
			quoted, strStart = true, i+1
		case ':':
			if strStart >= 0 && strEnd >= strStart {
				keyStart, keyEnd = strStart, strEnd
			}
		case ',':
			keyStart, keyEnd = 0, 0
		case '{', '[':
			kind := c
			if c == '[' && len(kinds) > 0 {
				switch top := kinds[len(kinds)-1]; {
				case top == 'v':
					samples++
				case top == '{' && isKey("value"):
					samples++
				case top == '{' && isKey("values"):
					kind = 'v'
				}
				if samples > limit {
					return samples, true
				}
			}
			if len(kinds) == cap(kinds) {
				return samples, false
			}
			kinds = append(kinds, kind)
			keyStart, keyEnd = 0, 0
		case '}', ']':
			if len(kinds) > 0 {
				kinds = kinds[:len(kinds)-1]
			}
		}
	}
	return samples, false
}
