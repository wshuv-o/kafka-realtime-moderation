package pipeline

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// worker owns one input partition while this instance is assigned it.
//
//	poll loop ──enqueue──► queue ──dispatch──► classify (concurrent, up to Window)
//	                                    │
//	                                    └─ futures, in offset order ──emit──► produce ──ack──► tracker.done
//
// Classification runs in parallel, so one slow model call doesn't hold up
// the partition. Emission waits for futures in offset order, so verdicts
// for one conversation are produced in the order its messages arrived.
type worker struct {
	p         *Pipeline
	partition int32
	tracker   *tracker

	ctx    context.Context // cancelled when the work is abandoned
	cancel context.CancelFunc

	mu       sync.Mutex
	queue    []*kgo.Record // fetched, not yet dispatched
	stopping bool          // set on revoke: take no new records
	paused   bool          // fetching paused by backpressure
	hwm      int64         // high watermark from the last fetch, for the lag metric
	base     int64         // first offset we saw, a lag baseline until our first commit

	inflight atomic.Int64 // queued + classifying + produced-but-unacknowledged

	wake    chan struct{}  // nudges the dispatcher
	ordered chan *future   // started work, in offset order
	emitted chan struct{}  // closed when the emitter exits
	acks    sync.WaitGroup // produce callbacks still outstanding
}

type future struct {
	in    *kgo.Record
	out   output
	ready chan struct{} // closed once out is set
}

func newWorker(p *Pipeline, partition int32) *worker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &worker{
		p: p, partition: partition, tracker: newTracker(),
		ctx: ctx, cancel: cancel, base: -1,
		wake:    make(chan struct{}, 1),
		ordered: make(chan *future, p.cfg.Window),
		emitted: make(chan struct{}),
	}
	go w.dispatch()
	go w.emitLoop()
	return w
}

// enqueue is called by the poll loop. It never blocks: the poll loop serves
// every partition, so blocking it for one would stall all of them. Instead,
// when this partition's window is full, its fetching is paused. The window
// can overshoot by at most one fetch, which was already in memory.
func (w *worker) enqueue(recs []*kgo.Record, hwm int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopping {
		return
	}
	w.queue = append(w.queue, recs...)
	w.hwm = hwm
	if w.base < 0 {
		w.base = recs[0].Offset
	}
	w.p.setLag(w)
	if n := w.inflight.Add(int64(len(recs))); n >= int64(w.p.cfg.Window) && !w.paused {
		w.paused = true
		w.p.cfg.Logger.Debug("pause", "partition", w.partition, "inflight", n, "queued", len(w.queue))
		w.p.pause(w.partition)
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// release is called when a record's output is acknowledged. Fetching resumes
// once the window has drained to half, so we don't flap pause/resume on
// every record.
func (w *worker) release() {
	if w.inflight.Add(-1) > int64(w.p.cfg.Window/2) {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.paused && !w.stopping {
		w.paused = false
		w.p.cfg.Logger.Debug("resume", "partition", w.partition, "queued", len(w.queue))
		w.p.resume(w.partition)
	}
}

// next returns the next queued record, waiting if needed; nil means stop.
func (w *worker) next() *kgo.Record {
	for {
		w.mu.Lock()
		if w.stopping {
			w.mu.Unlock()
			return nil // anything still queued is dropped: not processed, so not committed
		}
		if len(w.queue) > 0 {
			r := w.queue[0]
			w.queue[0] = nil
			w.queue = w.queue[1:]
			w.mu.Unlock()
			return r
		}
		w.mu.Unlock()
		select {
		case <-w.wake:
		case <-w.ctx.Done():
			return nil
		}
	}
}

func (w *worker) dispatch() {
	var unordered sync.WaitGroup // only used by the unsafeEmitInCompletionOrder test switch
	defer close(w.ordered)
	defer unordered.Wait()
	for {
		rec := w.next()
		if rec == nil {
			return
		}
		w.tracker.start(rec.Offset, rec.LeaderEpoch)
		f := &future{in: rec, ready: make(chan struct{})}
		if w.p.cfg.unsafeEmitInCompletionOrder {
			// The bug this switch demonstrates: queue each result when it's
			// ready rather than in offset order.
			unordered.Add(1)
			go func() {
				defer unordered.Done()
				f.out = w.p.process(w.ctx, rec)
				close(f.ready)
				select {
				case w.ordered <- f:
				case <-w.ctx.Done():
				}
			}()
			continue
		}
		select {
		case w.ordered <- f: // blocks when Window futures are waiting to be emitted
		case <-w.ctx.Done():
			return
		}
		go func() {
			f.out = w.p.process(w.ctx, rec)
			close(f.ready)
		}()
	}
}

func (w *worker) emitLoop() {
	defer close(w.emitted)
	for f := range w.ordered {
		select {
		case <-f.ready:
		case <-w.ctx.Done():
			return
		}
		if w.ctx.Err() != nil || !w.emit(f) {
			return
		}
	}
}

// emit produces one output record. It returns false after a (simulated) crash.
func (w *worker) emit(f *future) bool {
	p := w.p
	if p.cfg.unsafeCommitBeforeProduce {
		// The bug this test switch exists to demonstrate: the offset is
		// committed while the verdict exists only in this process's memory.
		w.tracker.done(f.in.Offset)
		p.commitNow(w)
	}
	if p.crashPoint() {
		return false
	}
	w.acks.Add(1)
	// Background context: once handed to the producer, a record should be
	// delivered even if we're shutting down; drain waits for it.
	p.cl.Produce(context.Background(), f.out.rec, func(_ *kgo.Record, err error) {
		defer w.acks.Done()
		if err != nil {
			p.fail(fmt.Errorf("producing output for partition %d offset %d: %w", f.in.Partition, f.in.Offset, err))
			return // not marked done, so its offset is never committed
		}
		// THE COMMIT POINT. The broker has acknowledged the output (acks=all,
		// idempotent producer), so this offset may now be committed.
		w.tracker.done(f.in.Offset)
		p.recordDelivered(f.in, f.out)
		w.release()
	})
	return true
}

func (w *worker) stop() {
	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// drain stops taking new records and waits, up to timeout, for records that
// were already started to be classified, produced and acknowledged. It
// returns false if it had to abandon some. Abandoned records aren't marked
// done, so the next owner reprocesses them: a possible duplicate verdict
// (same key), never a lost one.
func (w *worker) drain(timeout time.Duration) bool {
	w.stop()
	done := make(chan struct{})
	go func() {
		<-w.emitted
		w.acks.Wait()
		close(done)
	}()
	t := time.NewTimer(timeout)
	defer t.Stop()
	defer w.cancel()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

func (w *worker) abandon() {
	w.stop()
	w.cancel()
}
