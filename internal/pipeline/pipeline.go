// Package pipeline consumes messages from Kafka, classifies them, and
// produces one verdict per message, with at-least-once delivery (default) or
// Kafka transactions (Config.Transactional).
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// errCrashed is returned by Run after a simulated crash (tests only).
var errCrashed = errors.New("simulated crash")

type Pipeline struct {
	cfg Config
	clf Classifier
	m   *metrics
	cl  *kgo.Client

	mu      sync.Mutex
	workers map[int32]*worker // owned partitions

	// commitMu is held for every offset commit and for the whole of giving
	// up a partition. So a periodic commit can never land for a partition
	// after we've handed it to another instance, which could rewind its
	// progress.
	commitMu sync.Mutex

	stopRun  context.CancelCauseFunc
	crashed  atomic.Bool
	produced atomic.Int64 // outputs handed to the producer (for crashAfter)
	assigned atomic.Int64 // partitions owned, for /healthz
}

func New(cfg Config, clf Classifier) (*Pipeline, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Pipeline{cfg: cfg, clf: clf, m: newMetrics(), workers: map[int32]*worker{}}, nil
}

func (p *Pipeline) assignedCount() int { return int(p.assigned.Load()) }

// baseOpts are shared by both delivery modes.
func (p *Pipeline) baseOpts() []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(p.cfg.Brokers...),
		kgo.ConsumerGroup(p.cfg.Group),
		kgo.ConsumeTopics(p.cfg.InputTopic),
		// A brand-new group starts from the beginning, so nothing is skipped.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Never classify input from a producer transaction that was aborted.
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		// Rebalances wait until we've handed the polled records to workers.
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(p.cfg.SessionTimeout),
		kgo.HeartbeatInterval(p.cfg.HeartbeatInterval),
		// Output goes to the same partition number as its input (see checkTopics).
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		// The idempotent producer is on by default in franz-go: retries after
		// a lost ack can't write a record twice or out of order. It needs acks=all.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(time.Millisecond),
		// A fetch long-polls until data arrives or this much time passes.
		// The default is 5 s. On kfake I saw fetches occasionally wait the
		// full 5 s although data had arrived; 250 ms caps that worst case on
		// any broker, at the cost of a few empty fetches when idle.
		kgo.FetchMaxWait(250 * time.Millisecond),
	}
}

// Run consumes until ctx is cancelled (returns nil) or a produce fails for
// good (returns that error; restart the process and it resumes from the
// last commit).
func (p *Pipeline) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	p.stopRun = cancel
	if p.cfg.Transactional {
		return p.runTransactional(ctx)
	}

	cl, err := kgo.NewClient(append(p.baseOpts(),
		kgo.DisableAutoCommit(), // we commit ourselves, and only what's been delivered
		kgo.OnPartitionsAssigned(p.onAssigned),
		kgo.OnPartitionsRevoked(p.onRevoked),
		kgo.OnPartitionsLost(p.onLost),
	)...)
	if err != nil {
		return err
	}
	p.cl = cl
	if err := p.checkTopics(ctx); err != nil {
		cl.Close()
		return err
	}

	commitCtx, stopCommits := context.WithCancel(context.Background())
	committerDone := make(chan struct{})
	go func() {
		defer close(committerDone)
		p.commitLoop(commitCtx)
	}()

	for {
		fetches := cl.PollRecords(ctx, p.cfg.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			break
		}
		fetches.EachError(func(t string, part int32, err error) {
			p.cfg.Logger.Warn("fetch error", "topic", t, "partition", part, "err", err)
		})
		fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
			if len(fp.Records) == 0 {
				return
			}
			p.m.consumed.Add(float64(len(fp.Records)))
			p.mu.Lock()
			w := p.workers[fp.Partition]
			p.mu.Unlock()
			if w != nil {
				w.enqueue(fp.Records, fp.HighWatermark)
			}
		})
		cl.AllowRebalance()
	}

	stopCommits()
	<-committerDone
	if p.crashed.Load() {
		// A crash: no draining, no final commit. Whatever wasn't committed
		// is redelivered to the next instance.
		p.giveUp(context.Background(), p.ownedPartitions(), false)
	} else {
		// Graceful: finish in-flight work and commit it before leaving, so
		// the next owner starts exactly where we stopped.
		p.giveUp(context.Background(), p.ownedPartitions(), true)
	}
	cl.CloseAllowingRebalance() // leaves the group; the revoke callback finds nothing left to do

	if c := context.Cause(ctx); c != nil && !errors.Is(c, context.Canceled) {
		return c
	}
	return nil
}

// checkTopics makes sure all three topics exist with the same partition
// count. That's what lets a verdict go to the same partition number as its
// message, which keeps one conversation's verdicts in order.
func (p *Pipeline) checkTopics(ctx context.Context) error {
	names := []string{p.cfg.InputTopic, p.cfg.OutputTopic, p.cfg.DLQTopic}
	td, err := kadm.NewClient(p.cl).ListTopics(ctx, names...)
	if err != nil {
		return fmt.Errorf("listing topics: %w", err)
	}
	want := -1
	for _, n := range names {
		t, ok := td[n]
		if !ok || t.Err != nil {
			return fmt.Errorf("topic %q is missing (create it first)", n)
		}
		if want == -1 {
			want = len(t.Partitions)
		} else if len(t.Partitions) != want {
			return fmt.Errorf("topic %q has %d partitions, %q has %d: they must match", n, len(t.Partitions), names[0], want)
		}
	}
	return nil
}

func (p *Pipeline) onAssigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, part := range assigned[p.cfg.InputTopic] {
		if _, ok := p.workers[part]; !ok {
			p.workers[part] = newWorker(p, part)
		}
	}
	p.assigned.Store(int64(len(p.workers)))
	p.m.assigned.Set(float64(len(p.workers)))
	p.cfg.Logger.Info("partitions assigned", "partitions", assigned[p.cfg.InputTopic])
}

// onRevoked runs during a rebalance, before the partitions move to another
// instance. We finish in-flight work and commit it, so the new owner neither
// skips nor repeats anything.
func (p *Pipeline) onRevoked(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	p.giveUp(ctx, revoked[p.cfg.InputTopic], true)
}

// onLost means we were kicked out of the group (e.g. missed heartbeats). The
// partitions may already belong to someone else, so we must not commit.
func (p *Pipeline) onLost(ctx context.Context, _ *kgo.Client, lost map[string][]int32) {
	p.giveUp(ctx, lost[p.cfg.InputTopic], false)
}

func (p *Pipeline) ownedPartitions() []int32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	parts := make([]int32, 0, len(p.workers))
	for part := range p.workers {
		parts = append(parts, part)
	}
	return parts
}

// giveUp stops the workers for parts. With commit, it first drains them
// (bounded by DrainTimeout) and commits what finished.
func (p *Pipeline) giveUp(ctx context.Context, parts []int32, commit bool) {
	if len(parts) == 0 {
		return
	}
	p.commitMu.Lock()
	defer p.commitMu.Unlock()

	p.mu.Lock()
	var ws []*worker
	for _, part := range parts {
		if w, ok := p.workers[part]; ok {
			ws = append(ws, w)
			delete(p.workers, part)
		}
	}
	p.assigned.Store(int64(len(p.workers)))
	p.m.assigned.Set(float64(len(p.workers)))
	p.mu.Unlock()

	if commit && !p.crashed.Load() {
		var wg sync.WaitGroup
		for _, w := range ws {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if !w.drain(p.cfg.DrainTimeout) {
					p.cfg.Logger.Warn("drain timed out; unfinished records will be redelivered", "partition", w.partition)
				}
			}()
		}
		wg.Wait()
		p.commitLocked(ctx, ws)
	} else {
		for _, w := range ws {
			w.abandon()
		}
	}

	for _, w := range ws {
		w.mu.Lock()
		if w.paused {
			p.m.paused.Dec()
		}
		w.mu.Unlock()
		p.m.lag.DeleteLabelValues(partitionLabel(w.partition))
	}
	// A paused partition stays paused across rebalances unless resumed. If
	// it comes back to us later it must be fetchable again.
	p.cl.ResumeFetchPartitions(map[string][]int32{p.cfg.InputTopic: parts})
	p.cfg.Logger.Info("partitions released", "partitions", parts, "committed", commit)
}

func (p *Pipeline) commitLoop(ctx context.Context) {
	t := time.NewTicker(p.cfg.CommitInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.mu.Lock()
			ws := make([]*worker, 0, len(p.workers))
			for _, w := range p.workers {
				ws = append(ws, w)
			}
			p.mu.Unlock()
			p.commitMu.Lock()
			// Recheck ownership under commitMu: a partition given up between
			// the snapshot and here must not be committed.
			p.mu.Lock()
			owned := ws[:0]
			for _, w := range ws {
				if p.workers[w.partition] == w {
					owned = append(owned, w)
				}
			}
			p.mu.Unlock()
			p.commitLocked(ctx, owned)
			p.commitMu.Unlock()
		}
	}
}

// commitNow commits one partition immediately. Only the unsafe test mode uses
// it. (It would stall a drain, which holds commitMu, until DrainTimeout; the
// unsafe mode is only used in the crash test, which never drains.)
func (p *Pipeline) commitNow(w *worker) {
	p.commitMu.Lock()
	defer p.commitMu.Unlock()
	p.commitLocked(context.Background(), []*worker{w})
}

// commitLocked commits the safe offset of each worker. Caller holds commitMu.
// A failed commit isn't fatal: the offset stays uncommitted and is retried
// on the next interval. The worst case is redelivery, never a gap.
func (p *Pipeline) commitLocked(ctx context.Context, ws []*worker) {
	offsets := map[int32]kgo.EpochOffset{}
	byPart := map[int32]*worker{}
	for _, w := range ws {
		if off, epoch, ok := w.tracker.committable(); ok {
			offsets[w.partition] = kgo.EpochOffset{Epoch: epoch, Offset: off}
			byPart[w.partition] = w
		}
	}
	if len(offsets) == 0 {
		return
	}
	p.cl.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{p.cfg.InputTopic: offsets},
		func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
			if err != nil {
				p.m.commitFails.Inc()
				p.cfg.Logger.Warn("commit failed", "err", err)
				return
			}
			for _, t := range resp.Topics {
				for _, part := range t.Partitions {
					w := byPart[part.Partition]
					if w == nil {
						continue
					}
					if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
						p.m.commitFails.Inc()
						p.cfg.Logger.Warn("commit failed", "partition", part.Partition, "err", err)
						continue
					}
					w.tracker.setCommitted(offsets[part.Partition].Offset)
					w.mu.Lock()
					p.setLag(w)
					w.mu.Unlock()
				}
			}
		})
}

// setLag updates the lag gauge. Caller holds w.mu.
func (p *Pipeline) setLag(w *worker) {
	pos := max(w.tracker.lastCommitted(), w.base)
	if pos >= 0 && w.hwm >= pos {
		p.m.lag.WithLabelValues(partitionLabel(w.partition)).Set(float64(w.hwm - pos))
	}
}

func (p *Pipeline) pause(part int32) {
	p.cl.PauseFetchPartitions(map[string][]int32{p.cfg.InputTopic: {part}})
	p.m.paused.Inc()
	p.m.pauses.Inc()
}

func (p *Pipeline) resume(part int32) {
	p.cl.ResumeFetchPartitions(map[string][]int32{p.cfg.InputTopic: {part}})
	p.m.paused.Dec()
}

// crashPoint implements the crashAfter test switch.
func (p *Pipeline) crashPoint() bool {
	if p.crashed.Load() {
		return true
	}
	if p.cfg.crashAfter > 0 && p.produced.Add(1) > int64(p.cfg.crashAfter) {
		p.crashed.Store(true)
		p.stopRun(errCrashed)
		return true
	}
	return false
}

// fail stops the pipeline with err. Offsets already committed are safe;
// the failed record was never marked done, so it will be redelivered.
func (p *Pipeline) fail(err error) {
	if p.crashed.Load() {
		return // after a simulated crash, failing in-flight produces is expected
	}
	p.cfg.Logger.Error("pipeline failing", "err", err)
	p.stopRun(err)
}
