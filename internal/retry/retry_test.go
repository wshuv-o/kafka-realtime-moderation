package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDelayDoublesAndIsCapped(t *testing.T) {
	b := Backoff{Attempts: 10, Base: 10 * time.Millisecond, Max: 50 * time.Millisecond}
	want := []time.Duration{10, 20, 40, 50, 50, 50}
	for i, w := range want {
		if got := b.Delay(i + 1); got != w*time.Millisecond {
			t.Errorf("Delay(%d) = %v, want %v", i+1, got, w*time.Millisecond)
		}
	}
	if got := b.Delay(1000); got != 50*time.Millisecond { // no overflow on large n
		t.Errorf("Delay(1000) = %v", got)
	}
}

func TestDoStopsAfterAttempts(t *testing.T) {
	calls := 0
	start := time.Now()
	n, err := Do(context.Background(), Backoff{Attempts: 3, Base: 5 * time.Millisecond, Max: time.Second}, func() error {
		calls++
		return errors.New("boom")
	})
	if n != 3 || calls != 3 || err == nil {
		t.Fatalf("attempts=%d calls=%d err=%v", n, calls, err)
	}
	if el := time.Since(start); el < 15*time.Millisecond { // waited 5 + 10
		t.Fatalf("did not back off: %v", el)
	}
}

func TestDoSucceedsEventually(t *testing.T) {
	calls := 0
	n, err := Do(context.Background(), Backoff{Attempts: 5, Base: time.Millisecond, Max: time.Millisecond}, func() error {
		if calls++; calls < 3 {
			return errors.New("transient")
		}
		return nil
	})
	if n != 3 || err != nil {
		t.Fatalf("attempts=%d err=%v", n, err)
	}
}

func TestPermanentIsNotRetried(t *testing.T) {
	cause := errors.New("bad input")
	n, err := Do(context.Background(), Backoff{Attempts: 5, Base: time.Millisecond, Max: time.Millisecond}, func() error {
		return Permanent(cause)
	})
	if n != 1 || err != cause {
		t.Fatalf("attempts=%d err=%v", n, err)
	}
}

func TestDoStopsWhenContextIsDone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := Do(ctx, Backoff{Attempts: 5, Base: time.Hour, Max: time.Hour}, func() error { return errors.New("x") })
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("err=%v after %v", err, time.Since(start))
	}
}
