package proxy

import (
	"context"
	"sync"
)

// joinedReadsFanOut bounds the independent reads of one request that run at once.
const joinedReadsFanOut = 4

// joinReads runs independent reads at once (at most joinedReadsFanOut at a time) and returns when every one has
// finished: no read cancels another, so the set of calls a request makes is the same on every run, whatever the
// scheduling or the order the answers come back in (a canceled read reaches VictoriaLogs or not by timing alone, and a
// recording of the request would hold a different set each time). It returns the error of the first read, in the order
// the reads are given, after the join. Each read writes its answer to a variable of its own, so the result does not
// depend on which read finishes first.
func joinReads(ctx context.Context, reads ...func(context.Context) error) error {
	errs := make([]error, len(reads))
	slots := make(chan struct{}, joinedReadsFanOut)
	var wg sync.WaitGroup
	for i, read := range reads {
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			errs[i] = read(ctx)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
