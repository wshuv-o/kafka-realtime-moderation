package pipeline

import (
	"sort"
	"sync"
)

// tracker works out, for one partition, which offset is safe to commit.
//
// Records are started in offset order, but their verdicts can be acknowledged
// by the broker out of order (a DLQ record and a verdict go to different
// topics). Committing offset N tells Kafka "everything below N is done", so
// the safe commit point is just past the longest run of finished records at
// the front. Example: started 10,11,12,13; finished 10,12,13 -> commit 11.
// Once 11 finishes -> commit 14.
type tracker struct {
	mu      sync.Mutex
	pending []pendingOffset // started but not yet committable, in offset order

	next      int64 // offset to commit: everything below it is done (-1: nothing yet)
	nextEpoch int32 // leader epoch of record next-1, sent with the commit
	committed int64 // last offset successfully committed (-1: none by us)
}

type pendingOffset struct {
	offset int64
	epoch  int32 // leader epoch of the record, from the fetch
	done   bool
}

func newTracker() *tracker { return &tracker{next: -1, committed: -1} }

// start registers an offset. Calls must be in increasing offset order.
func (t *tracker) start(offset int64, epoch int32) {
	t.mu.Lock()
	t.pending = append(t.pending, pendingOffset{offset: offset, epoch: epoch})
	t.mu.Unlock()
}

// done marks an offset finished and advances the commit point if it can.
func (t *tracker) done(offset int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	i := sort.Search(len(t.pending), func(i int) bool { return t.pending[i].offset >= offset })
	if i == len(t.pending) || t.pending[i].offset != offset {
		return // not tracked (already popped); ignore
	}
	t.pending[i].done = true
	n := 0
	for n < len(t.pending) && t.pending[n].done {
		n++
	}
	if n > 0 {
		t.next = t.pending[n-1].offset + 1
		t.nextEpoch = t.pending[n-1].epoch
		t.pending = t.pending[n:]
	}
}

// committable returns the offset to commit, if it moved past the last commit.
func (t *tracker) committable() (offset int64, epoch int32, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.next, t.nextEpoch, t.next > t.committed
}

func (t *tracker) setCommitted(offset int64) {
	t.mu.Lock()
	if offset > t.committed {
		t.committed = offset
	}
	t.mu.Unlock()
}

func (t *tracker) lastCommitted() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.committed
}
