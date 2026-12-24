//go:build integration

package dispatch_test

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestWorkerAndReaperNoGoroutineLeakIntegration(t *testing.T) {
	env := newTestEnv(t)

	// Let runtime settle before recording baseline goroutine count.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	before := runtime.NumGoroutine()

	workerCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		env.app.DispatchWorker.StartWorker(workerCtx)
	}()
	go func() {
		defer wg.Done()
		env.app.DispatchWorker.StartReaper(workerCtx)
	}()

	time.Sleep(250 * time.Millisecond)
	cancel()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker/reaper did not stop within 5s of context cancellation")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("goroutine count did not return to baseline: before=%d after=%d", before, runtime.NumGoroutine())
}
