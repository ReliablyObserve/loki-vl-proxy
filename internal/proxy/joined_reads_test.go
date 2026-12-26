package proxy

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// joinReads runs every read, whatever another returns, never more than the fan-out at once, and answers the first
// error in the order the reads are given.
func TestJoinReadsRunsEveryReadAndKeepsOrder(t *testing.T) {
	errA, errB := errors.New("a"), errors.New("b")
	var ran atomic.Int32
	err := joinReads(context.Background(),
		func(context.Context) error { time.Sleep(20 * time.Millisecond); ran.Add(1); return errA },
		func(context.Context) error { ran.Add(1); return errB },
		func(context.Context) error { ran.Add(1); return nil })
	if err != errA || ran.Load() != 3 {
		t.Fatalf("err %v, ran %d: want the first read's error after all three ran", err, ran.Load())
	}
	if joinReads(context.Background()) != nil {
		t.Fatal("no reads")
	}
	var live, peak atomic.Int32
	reads := make([]func(context.Context) error, 12)
	for i := range reads {
		reads[i] = func(context.Context) error {
			n := live.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			live.Add(-1)
			return nil
		}
	}
	if err := joinReads(context.Background(), reads...); err != nil || peak.Load() > joinedReadsFanOut {
		t.Fatalf("err %v, peak %d: want at most %d at once", err, peak.Load(), joinedReadsFanOut)
	}
}

// A read does not see another's failure: the context is the caller's, never canceled by a sibling.
func TestJoinReadsNeverCancelsSiblings(t *testing.T) {
	var canceled atomic.Bool
	_ = joinReads(context.Background(),
		func(context.Context) error { return errors.New("fails at once") },
		func(ctx context.Context) error {
			time.Sleep(20 * time.Millisecond)
			canceled.Store(ctx.Err() != nil)
			return nil
		})
	if canceled.Load() {
		t.Fatal("a sibling's failure canceled a read")
	}
}
