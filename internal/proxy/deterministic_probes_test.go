package proxy

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A request marked by WithDeterministicProbes checks a window once: concurrent parts that ask for the same window
// share that check, as the remembered verdict lets an unmarked request. Another key or another window is checked on its
// own, a failed check is not shared, and a context without the mark checks every time.
//
// conformance: quality/metric-recording-scheduler-independent
func TestDeterministicMarkChecksAWindowOnce(t *testing.T) {
	t0 := time.Unix(1767225600, 0)
	ctx := WithDeterministicProbes(context.Background())
	m := deterministicMarkOf(ctx)
	if m == nil || !deterministicProbes(ctx) {
		t.Fatal("WithDeterministicProbes left no mark")
	}
	var calls atomic.Int32
	check := func() (string, bool, error) {
		calls.Add(1)
		time.Sleep(5 * time.Millisecond)
		return "acc", true, nil
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			acc, risky, err := m.window(ctx, "k", t0, t0.Add(time.Hour), check)
			if acc != "acc" || !risky || err != nil {
				t.Errorf("shared answer %q %v %v", acc, risky, err)
			}
		}()
	}
	wg.Wait()
	if n := calls.Load(); n != 1 {
		t.Fatalf("identical windows checked %d times, want once", n)
	}
	// Only the exact window is shared: a window inside it, a wider one and another key are each checked.
	m.window(ctx, "k", t0.Add(time.Nanosecond), t0.Add(time.Hour), check)
	m.window(ctx, "k", t0.Add(-time.Nanosecond), t0.Add(time.Hour), check)
	m.window(ctx, "other", t0, t0.Add(time.Hour), check)
	if n := calls.Load(); n != 4 {
		t.Fatalf("an inner window, a wider window and another key: %d calls, want 4", n)
	}
	// A failed check is not shared: the next part checks again, and its answer is shared.
	fail := func() (string, bool, error) { calls.Add(1); return "", false, context.Canceled }
	if _, _, err := m.window(ctx, "f", t0, t0.Add(time.Hour), fail); err == nil {
		t.Fatal("the failed check answered no error")
	}
	if acc, _, err := m.window(ctx, "f", t0, t0.Add(time.Hour), check); acc != "acc" || err != nil {
		t.Fatalf("after a failed check: %q %v, want the part's own answer", acc, err)
	}
	m.window(ctx, "f", t0, t0.Add(time.Hour), check)
	if n := calls.Load(); n != 6 {
		t.Fatalf("after a failed check: %d calls, want 6", n)
	}
	var unmarked *deterministicMark
	unmarked.window(context.Background(), "k", t0, t0.Add(time.Hour), check)
	unmarked.window(context.Background(), "k", t0, t0.Add(time.Hour), check)
	if n := calls.Load(); n != 8 {
		t.Fatalf("without the mark: %d calls, want every window checked (8)", n)
	}
	if deterministicMarkOf(context.WithValue(context.Background(), deterministicProbesKey{}, true)) != nil {
		t.Fatal("a bool mark has no window memo")
	}
}
