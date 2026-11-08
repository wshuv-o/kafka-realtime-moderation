package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// runTransactional is the exactly-once mode. Each poll is one transaction:
//
//	poll ─► begin ─► classify every record ─► produce outputs ─► end:
//	            the outputs AND the consumed offsets commit together, or neither does
//
// A crash anywhere before End leaves an open transaction. When the instance
// restarts with the same TransactionalID, Kafka fences the old producer and
// aborts that transaction, so a read_committed consumer of the verdicts never
// sees its records, and the messages are processed again from the last
// committed offset. The result is exactly one visible verdict per message.
//
// The trade: latency includes the whole batch plus a transaction commit, and
// a slow record holds up its batch.
func (p *Pipeline) runTransactional(ctx context.Context) error {
	setAssigned := func(delta map[string][]int32, sign int64) {
		p.assigned.Add(sign * int64(len(delta[p.cfg.InputTopic])))
		p.m.assigned.Set(float64(p.assigned.Load()))
	}
	opts := append(p.baseOpts(),
		kgo.TransactionalID(p.cfg.TransactionalID),
		kgo.TransactionTimeout(10*time.Second),
		// Don't read offsets that an in-progress transaction is about to change.
		kgo.RequireStableFetchOffsets(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, a map[string][]int32) { setAssigned(a, 1) }),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, r map[string][]int32) { setAssigned(r, -1) }),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, l map[string][]int32) { setAssigned(l, -1) }),
	)
	sess, err := kgo.NewGroupTransactSession(opts...)
	if err != nil {
		return err
	}
	p.cl = sess.Client()
	defer sess.CloseAllowingRebalance()
	if err := p.checkTopics(ctx); err != nil {
		return err
	}

	for {
		fetches := sess.PollRecords(ctx, p.cfg.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			break
		}
		fetches.EachError(func(t string, part int32, err error) {
			p.cfg.Logger.Warn("fetch error", "topic", t, "partition", part, "err", err)
		})
		if fetches.NumRecords() == 0 {
			sess.AllowRebalance()
			continue
		}
		if err := sess.Begin(); err != nil {
			return fmt.Errorf("begin transaction: %w", err)
		}
		p.m.consumed.Add(float64(fetches.NumRecords()))
		batch := p.processBatch(ctx, fetches)

		var (
			mu         sync.Mutex
			produceErr error
		)
		for _, f := range batch {
			if p.crashPoint() {
				return errCrashed // no End: the transaction stays open until it's fenced
			}
			sess.Produce(ctx, f.out.rec, func(_ *kgo.Record, err error) {
				if err != nil {
					mu.Lock()
					produceErr = errors.Join(produceErr, err)
					mu.Unlock()
				}
			})
		}

		// End flushes, then commits the outputs and the polled offsets in
		// one transaction. If a rebalance or a produce error got in the
		// way, it aborts instead and rewinds to the last committed offsets.
		try := kgo.TryCommit
		mu.Lock()
		if produceErr != nil {
			try = kgo.TryAbort
		}
		mu.Unlock()
		committed, err := sess.End(ctx, try)
		sess.AllowRebalance()
		if err != nil {
			return fmt.Errorf("end transaction: %w", err)
		}
		if !committed {
			p.m.txnAborted.Inc()
			p.cfg.Logger.Warn("transaction aborted; the batch will be redelivered", "produce_err", produceErr)
			continue
		}
		for _, f := range batch {
			p.recordDelivered(f.in, f.out) // latency is measured to the commit, when verdicts become visible
		}
	}
	if c := context.Cause(ctx); c != nil && !errors.Is(c, context.Canceled) {
		return c
	}
	return nil
}

// processBatch classifies every polled record. Partitions run in parallel,
// and within a partition up to Window records run in parallel; results are
// returned in offset order per partition.
func (p *Pipeline) processBatch(ctx context.Context, fetches kgo.Fetches) []*future {
	var parts [][]*future
	fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
		fs := make([]*future, len(fp.Records))
		for i, r := range fp.Records {
			fs[i] = &future{in: r}
		}
		parts = append(parts, fs)
	})
	var wg sync.WaitGroup
	for _, fs := range parts {
		wg.Add(1)
		go func() { // one launcher per partition
			defer wg.Done()
			sem := make(chan struct{}, p.cfg.Window)
			var pwg sync.WaitGroup
			for _, f := range fs {
				sem <- struct{}{}
				pwg.Add(1)
				go func() {
					defer func() { <-sem; pwg.Done() }()
					f.out = p.process(ctx, f.in)
				}()
			}
			pwg.Wait()
		}()
	}
	wg.Wait()
	var all []*future
	for _, fs := range parts {
		all = append(all, fs...)
	}
	return all
}
