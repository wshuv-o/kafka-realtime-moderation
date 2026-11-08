package pipeline

import "testing"

func TestTrackerCommitsOnlyTheFinishedPrefix(t *testing.T) {
	tr := newTracker()
	if _, _, ok := tr.committable(); ok {
		t.Fatal("nothing started, nothing to commit")
	}
	for _, o := range []int64{10, 11, 12, 13} {
		tr.start(o, 1)
	}
	tr.done(12)
	tr.done(13)
	if _, _, ok := tr.committable(); ok {
		t.Fatal("10 isn't done, so nothing may be committed")
	}
	tr.done(10)
	if off, _, ok := tr.committable(); !ok || off != 11 {
		t.Fatalf("want 11, got %d %v", off, ok)
	}
	tr.setCommitted(11)
	if _, _, ok := tr.committable(); ok {
		t.Fatal("already committed 11")
	}
	tr.done(11)
	if off, _, ok := tr.committable(); !ok || off != 14 {
		t.Fatalf("want 14, got %d %v", off, ok)
	}
}

func TestTrackerHandlesOffsetGapsAndEpochs(t *testing.T) {
	// Offsets can have gaps (transaction markers, compaction).
	tr := newTracker()
	tr.start(5, 1)
	tr.start(9, 2)
	tr.done(9)
	tr.done(5)
	tr.done(5) // a duplicate ack is ignored
	if off, epoch, ok := tr.committable(); !ok || off != 10 || epoch != 2 {
		t.Fatalf("want 10@2, got %d@%d %v", off, epoch, ok)
	}
}
