package middleware

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

// A shared call whose only waiter leaves because its own deadline passed ends
// at that deadline, never as a plain cancellation: the first waiter's
// deadline also bounds the call (keepDeadline), and both fire at the same
// instant, so which one the call saw first used to decide whether the proxy
// recorded the abandoned upstream call as 504 or as 499 (a client cancel that
// never happened).
//
// conformance: semantics/shared-call-ends-at-its-deadline
func TestSharedContext_LeaveAtTheDeadlineEndsAsADeadline(t *testing.T) {
	c := NewCoalescer()
	canceled := 0
	for i := 0; i < 200; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
		var callErr error
		done := make(chan struct{})
		_, _, _, err := c.DoWithGuardCtx(ctx, "k", func() bool { return true }, func(callCtx context.Context) (*http.Response, error) {
			defer close(done)
			<-callCtx.Done()
			callErr = callCtx.Err()
			return nil, callCtx.Err()
		})
		<-done
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiter error = %v, want its deadline", err)
		}
		if !errors.Is(callErr, context.DeadlineExceeded) {
			canceled++
		}
	}
	if canceled != 0 {
		t.Fatalf("%d of 200 calls ended by the waiter's deadline saw a plain cancellation", canceled)
	}
}

// The last waiter leaving for a cancellation of its own cancels the call; a
// waiter that leaves at an earlier deadline than the call's also does.
//
// conformance: semantics/shared-call-ends-at-its-deadline
func TestSharedContext_LeaveOnCancelCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := NewSharedContext(ctx, true)
	cancel()
	s.LeaveWith(ctx.Err())
	if !errors.Is(s.Context().Err(), context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", s.Context().Err())
	}
	long, cancelLong := context.WithTimeout(context.Background(), time.Hour)
	defer cancelLong()
	s = NewSharedContext(long, true)
	s.LeaveWith(context.DeadlineExceeded) // a joiner whose own, earlier deadline passed
	if !errors.Is(s.Context().Err(), context.Canceled) {
		t.Fatalf("err = %v, want the call cancelled", s.Context().Err())
	}
}
