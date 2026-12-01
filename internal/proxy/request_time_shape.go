package proxy

import (
	"net/http"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// requestTimeShape classifies the window of r as the client sent it: how near
// now it ends and the grid its start lies on (loki_vl_proxy_request_time_shape_total).
// An instant query's time stands for both. ok is false when a bound does not
// parse (the request is refused later). It does not allocate for the integer
// bounds Grafana sends.
func (p *Proxy) requestTimeShape(endpoint string, r *http.Request, now time.Time) (metrics.TimeShapeEnd, metrics.TimeShapeStart, bool) {
	var endRaw, startRaw string
	if endpoint == "query" {
		endRaw = strings.TrimSpace(r.FormValue("time"))
		startRaw = endRaw
	} else {
		endRaw = strings.TrimSpace(firstNonEmpty(r.FormValue("end"), r.FormValue("to")))
		startRaw = strings.TrimSpace(firstNonEmpty(r.FormValue("start"), r.FormValue("from")))
	}
	end := metrics.TimeShapeEndNearNow
	if endRaw != "" {
		endNs, ok := lokiBoundUnixNano(endRaw)
		if !ok {
			return 0, 0, false
		}
		age := time.Duration(max(now.UnixNano()-endNs, 0))
		window, nearNowOn := p.nearNowWindow(endpoint)
		switch {
		case nearNowOn && age <= window:
		case age <= p.queryRangeFreshness:
			end = metrics.TimeShapeEndFresh
		default:
			end = metrics.TimeShapeEndSettled
		}
	}
	start := metrics.TimeShapeStartNone
	if startRaw != "" {
		startNs, ok := lokiBoundUnixNano(startRaw)
		if !ok {
			return 0, 0, false
		}
		var step time.Duration
		stepOK := false
		if raw := strings.TrimSpace(r.FormValue("step")); raw != "" {
			step, stepOK = stepWithoutAllocating(raw)
		}
		switch {
		case stepOK && step > 0 && startNs%int64(step) == 0:
			start = metrics.TimeShapeStartStep
		case startNs%int64(time.Minute) == 0:
			start = metrics.TimeShapeStartMinute
		}
	}
	return end, start, true
}
