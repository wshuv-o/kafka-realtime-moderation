package pipeline

import (
	"errors"
	"log/slog"
	"time"

	"github.com/wshuv-o/kafka-realtime-moderation/internal/retry"
)

// Config for a pipeline instance. Zero values get the defaults in withDefaults.
type Config struct {
	Brokers []string
	Group   string // consumer group; instances with the same group share partitions

	InputTopic  string // default "messages"
	OutputTopic string // default "verdicts"
	DLQTopic    string // default "messages.dlq"

	// Window is the most records one partition may have in flight (queued,
	// being classified, or produced but not yet acknowledged). When it's full,
	// fetching for that partition pauses until it drains to half.
	Window int

	MaxPollRecords int           // records per poll, across partitions
	CommitInterval time.Duration // how often finished offsets are committed
	DrainTimeout   time.Duration // on revoke: how long to wait for in-flight work before abandoning it

	// Retry applies to classifier crashes (panics). Parse failures are not
	// retried: the same bytes will fail the same way.
	Retry retry.Backoff

	// Transactional switches to Kafka transactions: verdicts and offset
	// commits are written atomically (exactly-once inside Kafka).
	Transactional   bool
	TransactionalID string // must be stable per instance across restarts

	SessionTimeout    time.Duration
	HeartbeatInterval time.Duration

	// ObserveLatency, if set, is called with the end-to-end latency of every
	// output record (message timestamp to verdict acknowledged). The load
	// generator uses it to compute exact percentiles.
	ObserveLatency func(time.Duration)

	Logger *slog.Logger

	// Test-only switches. They are unexported so only this package's tests
	// can set them; each exists to prove a test can fail.

	// crashAfter simulates the process dying after this many output records
	// were handed to the producer: nothing after that is produced or committed.
	crashAfter int
	// unsafeCommitBeforeProduce commits a record's offset before producing
	// its verdict: the classic at-most-once bug.
	unsafeCommitBeforeProduce bool
	// unsafeEmitInCompletionOrder produces verdicts as soon as each is ready,
	// instead of in offset order.
	unsafeEmitInCompletionOrder bool
}

func (c Config) withDefaults() Config {
	def := func(s *string, v string) {
		if *s == "" {
			*s = v
		}
	}
	def(&c.InputTopic, "messages")
	def(&c.OutputTopic, "verdicts")
	def(&c.DLQTopic, "messages.dlq")
	def(&c.Group, "stream-safety")
	if c.Window <= 0 {
		c.Window = 256
	}
	if c.MaxPollRecords <= 0 {
		c.MaxPollRecords = 1000
	}
	if c.CommitInterval <= 0 {
		c.CommitInterval = 500 * time.Millisecond
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = 5 * time.Second
	}
	if c.Retry.Attempts <= 0 {
		c.Retry = retry.Backoff{Attempts: 3, Base: 10 * time.Millisecond, Max: 100 * time.Millisecond}
	}
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = 10 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return c
}

func (c Config) validate() error {
	if len(c.Brokers) == 0 {
		return errors.New("no brokers")
	}
	if c.Transactional && c.TransactionalID == "" {
		return errors.New("transactional mode needs a TransactionalID")
	}
	return nil
}
