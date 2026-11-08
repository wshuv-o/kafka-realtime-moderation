// Package retry runs a function with bounded exponential backoff.
package retry

import (
	"context"
	"errors"
	"time"
)

// Backoff says how many times to try and how long to wait in between.
// The waits are Base, 2*Base, 4*Base, ..., each capped at Max. With
// Attempts=3, Base=10ms, Max=100ms the worst case is 10+20 = 30ms of waiting,
// which is why a poison message can only hold its partition up briefly.
type Backoff struct {
	Attempts int           // total tries, including the first (minimum 1)
	Base     time.Duration // wait before the first retry
	Max      time.Duration // cap on any single wait
}

// Delay returns the wait before retry number n (n=1 is the first retry).
func (b Backoff) Delay(n int) time.Duration {
	d := b.Base
	for i := 1; i < n; i++ {
		d *= 2
		if d >= b.Max {
			return b.Max
		}
	}
	return min(d, b.Max)
}

type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent marks an error as not worth retrying; Do returns it immediately.
func Permanent(err error) error { return permanentError{err} }

// Do calls fn until it succeeds, returns a Permanent error, runs out of
// attempts, or ctx is done. It returns how many times fn was called and the
// last error (unwrapped from Permanent).
func Do(ctx context.Context, b Backoff, fn func() error) (attempts int, err error) {
	for attempts = 1; ; attempts++ {
		err = fn()
		if err == nil {
			return attempts, nil
		}
		var p permanentError
		if errors.As(err, &p) {
			return attempts, p.err
		}
		if attempts >= b.Attempts {
			return attempts, err
		}
		t := time.NewTimer(b.Delay(attempts))
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return attempts, ctx.Err()
		}
	}
}
