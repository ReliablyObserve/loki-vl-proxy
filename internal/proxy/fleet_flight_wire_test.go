package proxy

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

func readFleet(b []byte, maxValue int) (fleetAnswer, error) {
	return readFleetAnswer(bufio.NewReader(bytes.NewReader(b)), maxValue, func() {})
}

// An answer the owner writes reads back whole after any number of heartbeats; a cut, unknown, oversized or
// unshared answer is no answer.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetWire_AnswersAndRefusals(t *testing.T) {
	value := []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}trailer`)
	work := metrics.VLWork{Calls: 2, Duration: 65 * time.Millisecond, Bytes: 63, Rows: 0}
	frame := appendFleetValueHead([]byte{fleetFrameHeartbeat, fleetFrameHeartbeat}, 30*time.Second, work, metrics.FleetFlightLeader, len(value))
	frame = append(frame, value...)
	a, err := readFleet(frame, len(value))
	if err != nil || !bytes.Equal(a.value, value) || a.ttl != 30*time.Second || a.work != work || a.role != metrics.FleetFlightLeader {
		t.Fatalf("read back %+v, %v", a, err)
	}
	failure := fleetFailureAnswer{status: 500, class: cache.ErrorTransient, need: queryplan.FailBackend, windowFree: true,
		header: http.Header{"Content-Type": {"text/plain; charset=utf-8"}}, body: []byte("Internal Server Error\n")}
	f, err := readFleet(appendFleetFailure([]byte{fleetFrameHeartbeat}, failure), 1<<20)
	if err != nil || f.failure == nil || f.failure.status != 500 || f.failure.class != cache.ErrorTransient || f.failure.need != queryplan.FailBackend ||
		!f.failure.windowFree || !bytes.Equal(f.failure.body, failure.body) || f.failure.header.Get("Content-Type") == "" {
		t.Fatalf("failure read back %+v, %v", f.failure, err)
	}
	never := failure
	never.class = cache.ErrorNever
	ok200 := failure
	ok200.status = 200
	for name, c := range map[string]struct {
		b    []byte
		max  int
		want error
	}{
		"unshared":               {[]byte{fleetFrameHeartbeat, fleetFrameUnshared}, 1 << 20, errFleetUnshared},
		"cut value":              {frame[:len(frame)-3], 1 << 20, io.ErrUnexpectedEOF},
		"cut head":               {frame[:4], 1 << 20, io.ErrUnexpectedEOF},
		"only beats":             {[]byte{fleetFrameHeartbeat}, 1 << 20, io.ErrUnexpectedEOF},
		"empty":                  {nil, 1 << 20, io.ErrUnexpectedEOF},
		"unknown frame":          {[]byte{'Z'}, 1 << 20, errFleetFrame},
		"above bound":            {frame, len(value) - 1, errFleetTooLarge},
		"no ttl":                 {append(appendFleetValueHead(nil, 0, work, 0, 1)[:1], 0, 0, 0, 0, 0, 0, 1, 'x'), 1 << 20, errFleetFrame},
		"failure of class never": {appendFleetFailure(nil, never), 1 << 20, errFleetFrame},
		"failure with a 200":     {appendFleetFailure(nil, ok200), 1 << 20, errFleetFrame},
		"cut failure":            {appendFleetFailure(nil, failure)[:8], 1 << 20, io.ErrUnexpectedEOF},
		"ttl overflow":           {[]byte{fleetFrameValue, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f, 0, 0, 0, 0, 0, 1, 'x'}, 1 << 20, errFleetFrame},
	} {
		if _, err := readFleet(c.b, c.max); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
}

// The reader ends on any bytes and never returns a value above its bound; what it accepts reads back unchanged.
func FuzzReadFleetAnswer(f *testing.F) {
	value := []byte(`{"status":"success"}`)
	head := appendFleetValueHead([]byte{fleetFrameHeartbeat}, time.Minute, metrics.VLWork{Calls: 1}, metrics.FleetFlightJoinerRemote, len(value))
	f.Add(append(head, value...), 64)
	f.Add([]byte{fleetFrameUnshared}, 64)
	f.Add(appendFleetFailure(nil, fleetFailureAnswer{status: 400, class: cache.ErrorRequest, header: http.Header{}, body: []byte("parse error")}), 64)
	f.Add([]byte{fleetFrameValue, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}, 64)
	f.Fuzz(func(t *testing.T, b []byte, maxValue int) {
		if maxValue > 1<<20 {
			maxValue = 1 << 20
		}
		beats := 0
		a, err := readFleetAnswer(bufio.NewReader(bytes.NewReader(b)), maxValue, func() { beats++ })
		if beats > len(b) {
			t.Fatalf("%d beats for %d bytes", beats, len(b))
		}
		if err != nil {
			return
		}
		if a.failure != nil {
			if a.failure.status < 400 || a.failure.status > 599 || !fleetSharedClass(a.failure.class) || len(a.failure.body) > errorFlightMaxAnswerBytes {
				t.Fatalf("accepted failure %+v", a.failure)
			}
			b2, err := readFleet(appendFleetFailure(nil, *a.failure), maxValue)
			if err != nil || b2.failure == nil || b2.failure.status != a.failure.status || !bytes.Equal(b2.failure.body, a.failure.body) {
				t.Fatalf("failure round trip %+v, %v", b2.failure, err)
			}
			return
		}
		if len(a.value) > max(maxValue, 0) || a.ttl <= 0 {
			t.Fatalf("accepted value of %d bytes (bound %d), ttl %v", len(a.value), maxValue, a.ttl)
		}
		again := append(appendFleetValueHead(nil, a.ttl, a.work, a.role, len(a.value)), a.value...)
		b2, err := readFleet(again, maxValue)
		if err != nil || !bytes.Equal(b2.value, a.value) || b2.work != a.work || b2.role != a.role {
			t.Fatalf("round trip %+v, %v", b2, err)
		}
	})
}
