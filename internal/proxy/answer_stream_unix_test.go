//go:build unix

package proxy

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// answerStreamSmallBuffers gives a socket small send and receive buffers before it connects (an accepted socket
// takes its listener's), so a reader that reads slowly holds the writer back at once.
func answerStreamSmallBuffers(_, _ string, c syscall.RawConn) error {
	var err error
	if cerr := c.Control(func(fd uintptr) {
		if err = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF, 16<<10); err == nil {
			err = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 16<<10)
		}
	}); cerr != nil {
		return cerr
	}
	return err
}

// answerStreamNoisySeries is answerStreamSeries with values of many digits, so gzip shrinks the answer about as
// much as a real one and a slow gzip reader holds the writer back too.
func answerStreamNoisySeries(n int) map[string]manualSeriesSamples {
	series := answerStreamSeries(n)
	rng := rand.New(rand.NewSource(1))
	for _, s := range series {
		for i := range s.Samples {
			s.Samples[i].value = math.Round(rng.Float64()*1e9) / 1e3
		}
	}
	return series
}

// answerStreamReader reads an answer as a client does: at rate bytes a second of the answer (after gzip), pausing
// for pause once halfway, or, with stall, reading nothing from stallAt bytes on until stall is closed.
type answerStreamReader struct {
	rate    float64
	pause   time.Duration
	stallAt int
	stall   chan struct{}
}

// read requests the answer and returns what the reader read and the read error.
func (r answerStreamReader) read(t *testing.T, addr string, gz bool, size int) ([]byte, error) {
	t.Helper()
	c, err := (&net.Dialer{Control: answerStreamSmallBuffers}).Dial("tcp", addr)
	if err != nil {
		t.Error(err)
		return nil, err
	}
	defer c.Close()
	req := "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n"
	if gz {
		req += "Accept-Encoding: gzip\r\n"
	}
	if _, err := io.WriteString(c, req+"\r\n"); err != nil {
		return nil, err
	}
	resp, err := http.ReadResponse(bufio.NewReaderSize(c, 4<<10), nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body := io.Reader(resp.Body)
	if gz {
		if resp.Header.Get("Content-Encoding") != "gzip" {
			t.Errorf("content encoding %q", resp.Header.Get("Content-Encoding"))
		}
		zr, err := gzip.NewReader(resp.Body)
		if err != nil {
			return nil, err
		}
		body = zr
	}
	out := make([]byte, 0, size)
	piece := make([]byte, 4<<10)
	began, paused := time.Now(), false
	for {
		if r.stall != nil && len(out) >= r.stallAt {
			<-r.stall
			_, err := io.ReadAll(body)
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return out, err
		}
		if r.pause > 0 && !paused && len(out) >= size/2 {
			paused = true
			time.Sleep(r.pause)
			began = began.Add(r.pause)
		}
		n, err := body.Read(piece)
		out = append(out, piece[:n]...)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if r.rate > 0 {
			if ahead := time.Duration(float64(len(out))/r.rate*float64(time.Second)) - time.Since(began); ahead > 0 {
				time.Sleep(ahead)
			}
		}
	}
}

// A streamed answer has a bounded lifetime: it is written within the write timeout after the request started, and
// at a minimum pace (the buffered bound over that time) with an eighth of the lifetime as slack. A reader that
// keeps that pace and can take the answer in time reads it whole, also several at once and with a pause inside the
// slack; a reader that stops, one below the pace and one that cannot finish in time are cut off (counted by
// outcome), the first two well before the lifetime ends; each reads a body that never parses, and the request's
// heavy slot is free once it ends. Plain and gzip.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestAnswerStreamLifetimeAndPace(t *testing.T) {
	// Lifetime 6 s: the pace is the 6 MiB bound over it, 1 MiB/s, with 0.75 s of slack. Streaming starts at 64 KiB
	// (the test threshold), so an answer of about 10 MB streams from its start. Three adequate gzip readers at once
	// need the encoder's and gzip's CPU inside the lifetime: 6 s leaves a loaded CI runner room for it.
	const lifetime, bound = 6 * time.Second, 6 << 20
	series := answerStreamNoisySeries(5000)
	want := answerStreamBuffered(t, series)
	if len(want) < 6<<20 || len(want) > 12<<20 {
		t.Fatalf("reference answer of %d bytes", len(want))
	}
	answerStreamThreshold.Store(64 << 10)
	t.Cleanup(func() { answerStreamThreshold.Store(0) })
	p := answerStreamProxy(t, true, bound, Config{StreamedAnswerWriteTimeout: lifetime, BackendMaxConcurrentHeavyQueries: 3, BackendHeavyQueryQueueWait: time.Second})
	inUse := func() int { n, _ := p.heavyQueryLimiter.stats(); return n }
	var served atomic.Int64
	var lastEnd atomic.Int64
	handler := http.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { lastEnd.Store(time.Now().UnixNano()); served.Add(1) }()
		rt := newRequestTelemetry()
		rt.start = time.Now()
		root := &statusCapture{ResponseWriter: w, code: http.StatusOK}
		rt.answerRoot = root
		ctx := p.withMetadataSeries(context.WithValue(r.Context(), requestTelemetryKey, rt), answerStreamQuery)
		finish := p.armAnswerStream(ctx, root, "0", "")
		if finish == nil {
			t.Error("the request was not armed")
			return
		}
		defer finish()
		// A heavy read of the request: its slot is held to the end of the write.
		admission, err := p.admitBackendRequest(ctx, "/select/logsql/stats_query_range", url.Values{"query": {"*"}})
		if err != nil {
			t.Error(err)
			return
		}
		admission.Release()
		p.writeHitsRangeMetricMatrixFolded(ctx, root, "count_over_time", series, answerStreamStart, answerStreamEnd, answerStreamStep, answerStreamWindow, nil)
	}))
	for _, gz := range []bool{false, true} {
		h := handler
		if gz {
			h = mw.CompressionHandlerWithOptions(handler, mw.CompressionOptions{Mode: "gzip"})
		}
		ln, err := (&net.ListenConfig{Control: answerStreamSmallBuffers}).Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := &http.Server{Handler: h, ReadHeaderTimeout: time.Second, WriteTimeout: lifetime}
		go func() { _ = srv.Serve(ln) }()
		addr := ln.Addr().String()
		// waitServed waits until n requests ended and checks the heavy slots are free.
		waitServed := func(t *testing.T, n int64) {
			t.Helper()
			for until := time.Now().Add(3 * lifetime); served.Load() < n; time.Sleep(5 * time.Millisecond) {
				if time.Now().After(until) {
					t.Fatalf("%d of %d requests ended", served.Load(), n)
				}
			}
			if inUse() != 0 {
				t.Fatalf("%d heavy slots held after the requests ended", inUse())
			}
		}
		t.Run(fmt.Sprintf("gzip=%v", gz), func(t *testing.T) {
			// Adequate readers: about three times the pace the answer needs to end in time, three at once; and one
			// that pauses halfway for less than the slack.
			var errs [3]error
			var bodies [3][]byte
			done := make(chan struct{}, 3)
			n := served.Load()
			for i := range 3 {
				go func() {
					bodies[i], errs[i] = answerStreamReader{rate: 6 << 20}.read(t, addr, gz, len(want))
					done <- struct{}{}
				}()
			}
			for range 3 {
				<-done
			}
			waitServed(t, n+3)
			for i := range 3 {
				if errs[i] != nil || string(bodies[i]) != string(want) {
					t.Fatalf("adequate reader %d: %d of %d bytes, error %v", i, len(bodies[i]), len(want), errs[i])
				}
			}
			if got, err := (answerStreamReader{rate: 8 << 20, pause: 300 * time.Millisecond}).read(t, addr, gz, len(want)); err != nil || string(got) != string(want) {
				t.Fatalf("reader with a pause: %d of %d bytes, error %v", len(got), len(want), err)
			}
			for _, tc := range []struct {
				name    string
				reader  answerStreamReader
				outcome string
				within  time.Duration
			}{
				{"stops reading", answerStreamReader{stallAt: 512 << 10, stall: make(chan struct{})}, "aborted_pace", lifetime * 3 / 4},
				{"below the pace", answerStreamReader{rate: 256 << 10}, "aborted_pace", lifetime * 3 / 4},
				{"too slow to end in time", answerStreamReader{rate: 5 << 18}, "aborted_lifetime", lifetime + lifetime/8},
			} {
				t.Run(tc.name, func(t *testing.T) {
					before, n := internalOperationCount(p, "answer_stream", tc.outcome), served.Load()
					began := time.Now()
					type result struct {
						body []byte
						err  error
					}
					res := make(chan result, 1)
					go func() {
						body, err := tc.reader.read(t, addr, gz, len(want))
						res <- result{body, err}
					}()
					waitServed(t, n+1)
					took := time.Duration(lastEnd.Load() - began.UnixNano())
					if tc.reader.stall != nil {
						close(tc.reader.stall)
					}
					got := <-res
					if got.err == nil || json.Valid(got.body) || len(got.body) >= len(want) {
						t.Fatalf("a cut-off answer read as complete: %d of %d bytes, error %v", len(got.body), len(want), got.err)
					}
					if took > tc.within {
						t.Fatalf("cut off after %v, past %v", took, tc.within)
					}
					if after := internalOperationCount(p, "answer_stream", tc.outcome); after != before+1 {
						t.Fatalf("%s counted %v times (aborted %v, aborted_pace %v, aborted_lifetime %v)", tc.outcome, after-before,
							internalOperationCount(p, "answer_stream", "aborted"), internalOperationCount(p, "answer_stream", "aborted_pace"), internalOperationCount(p, "answer_stream", "aborted_lifetime"))
					}
					t.Logf("cut off after %v at %d of %d bytes", took, len(got.body), len(want))
				})
			}
		})
		_ = srv.Close()
	}
}
