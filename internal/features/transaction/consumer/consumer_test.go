package consumer

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestWaitForRetryWaitsForRemainingInterval checks that waitForRetry
// doesn't finish too early, or take longer than expected
func TestWaitForRetryWaitsForRemainingInterval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	startedAt := time.Now()
	err := waitForRetry(ctx, startedAt, 100*time.Millisecond)
	elapsed := time.Since(startedAt)

	if err != nil {
		t.Fatalf("waitForRetry() error = %v, want nil", err)
	}
	// check that func hasn't finished too early
	if elapsed < 100*time.Millisecond {
		t.Fatalf("waitForRetry() returned after %v, want at least 100ms", elapsed)
	}
	// check that func hasn't finished too late
	if elapsed > 300*time.Millisecond {
		t.Fatalf("waitForRetry() took %v, want about 100ms", elapsed)
	}
}

// TestWaitForRetryReturnsContextErrorWhenCanceled tests case <-ctx.Done() for waitForRetry()
func TestWaitForRetryReturnsContextErrorWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := waitForRetry(ctx, time.Now(), time.Minute)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("waitForRetry() error = %v, want %v", err, context.Canceled)
	}
}
