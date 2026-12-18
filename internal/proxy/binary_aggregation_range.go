package proxy

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A wide binary range can exceed the manual metric response limit before its
// outer aggregation reduces the series. Retry only that bounded failure on
// disjoint evaluation steps. Each step is independent, so folding each part
// before merging gives the same series and values as folding the whole range.
//
// The operation's answer is a vector the chain reduces, and Loki counts
// max_query_series on the folded answer only (registry limits/series-limit-error):
// the operands are read under the raw-row budget (withReducedOperandBudget), a
// comparison with a number inside the chain (`count(sum by (id) (...) >= 3)`:
// without `bool` the series that fail are dropped, with it every series stays
// valued 0 or 1, as the binary route evaluates it) and a join
// (`count by (l) (a * on (id) group_left (r) b)`) see every group of their
// operands, and the tenant's limit is applied to the fold (capWithoutFold).
func (p *Proxy) binaryAggregationResponse(r *http.Request, binary *logqlpkg.BinOpExpr, chain []*logqlpkg.VectorAggregation, resultType string, depth int) *bufferedResponseWriter {
	buf := &bufferedResponseWriter{}
	p.proxyBinaryLogQL(buf, p.withReducedOperandBudget(r), binary, resultType)
	if buf.code == 0 || buf.code == http.StatusOK {
		for _, agg := range chain {
			buf.body = foldBinaryAggregation(buf.body, agg)
		}
		capped, err := p.capWithoutFold(r.Context(), buf.body)
		if err != nil {
			failed := &bufferedResponseWriter{}
			p.writeErr(failed, r.Context(), err)
			return failed
		}
		buf.body = capped
		return buf
	}
	if resultType != "matrix" || depth >= 6 || buf.code != http.StatusInternalServerError || !errors.Is(buf.failure, errManualMetricResponseTooLarge) {
		return buf
	}
	leftReq, rightReq, ok := splitBinaryAggregationRange(r)
	if !ok {
		return buf
	}
	left := p.binaryAggregationResponse(leftReq, binary, chain, resultType, depth+1)
	if left.code != 0 && left.code != http.StatusOK {
		return left
	}
	right := p.binaryAggregationResponse(rightReq, binary, chain, resultType, depth+1)
	if right.code != 0 && right.code != http.StatusOK {
		return right
	}
	merged, err := mergeBinaryAggregationRanges(left.body, right.body, p.limits().BufferedBackendBodyBytes)
	if err != nil {
		failed := &bufferedResponseWriter{}
		p.writeErr(failed, r.Context(), err)
		return failed
	}
	merged, err = p.capWithoutFold(r.Context(), merged)
	if err != nil {
		failed := &bufferedResponseWriter{}
		p.writeErr(failed, r.Context(), err)
		return failed
	}
	result := &bufferedResponseWriter{body: merged}
	copyHeaders(result.Header(), left.Header())
	copyHeaders(result.Header(), right.Header())
	return result
}

func splitBinaryAggregationRange(r *http.Request) (*http.Request, *http.Request, bool) {
	start, startOK := parseLokiTimeToUnixNano(r.FormValue("start"))
	end, endOK := parseLokiTimeToUnixNano(r.FormValue("end"))
	step, stepOK := parsePositiveStepDuration(r.FormValue("step"))
	if !startOK || !endOK || !stepOK || end <= start || int64(step) <= 0 {
		return nil, nil, false
	}
	points := (end-start)/int64(step) + 1
	if points < 2 {
		return nil, nil, false
	}
	leftEnd := start + (points/2-1)*int64(step)
	rightStart := leftEnd + int64(step)
	return binaryAggregationRangeAt(r, start, leftEnd), binaryAggregationRangeAt(r, rightStart, end), true
}

func binaryAggregationRangeAt(r *http.Request, start, end int64) *http.Request {
	child := cloneMetricQueryRequest(r, r.FormValue("query"))
	params := child.URL.Query()
	for key, value := range map[string]int64{"start": start, "end": end} {
		encoded := strconv.FormatInt(value, 10)
		child.Form.Set(key, encoded)
		if child.Method == http.MethodPost {
			child.PostForm.Set(key, encoded)
		}
		params.Set(key, encoded)
	}
	child.URL.RawQuery = params.Encode()
	return child
}

func mergeBinaryAggregationRanges(left, right []byte, limit int) ([]byte, error) {
	type series struct {
		Metric map[string]string `json:"metric"`
		Values [][]any           `json:"values"`
	}
	type answer struct {
		Data struct {
			ResultType string   `json:"resultType"`
			Result     []series `json:"result"`
		} `json:"data"`
	}
	combined := map[string]*series{}
	for _, body := range [][]byte{left, right} {
		var response answer
		if err := json.Unmarshal(body, &response); err != nil || response.Data.ResultType != "matrix" {
			return nil, fmt.Errorf("invalid binary aggregation range response")
		}
		for _, item := range response.Data.Result {
			key := binaryLabelKey(item.Metric)
			if prior := combined[key]; prior != nil {
				prior.Values = append(prior.Values, item.Values...)
			} else {
				copy := item
				combined[key] = &copy
			}
		}
	}
	result := make([]*series, 0, len(combined))
	for _, item := range combined {
		result = append(result, item)
	}
	sort.Slice(result, func(i, j int) bool { return compareLabelSets(result[i].Metric, result[j].Metric) < 0 })
	body, err := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": result}})
	if err != nil {
		return nil, err
	}
	if len(body) > limit {
		return nil, newManualMetricResponseTooLarge(int64(limit))
	}
	return body, nil
}
