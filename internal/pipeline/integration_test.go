package pipeline

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/wshuv-o/kafka-realtime-moderation/internal/classify"
)

// crashThenRestart runs instance A until it "crashes" two thirds of the way
// through, then a fresh instance B until everything is committed, and
// returns what ended up in the verdicts topic.
func crashThenRestart(t *testing.T, e *env, ms []classify.Message, mutate func(*Config)) verdictReport {
	t.Helper()
	cfgA := e.config()
	cfgA.crashAfter = len(ms) * 2 / 3
	if mutate != nil {
		mutate(&cfgA)
	}
	a := e.start(cfgA, rulesOnly())

	// First half: processed and committed, so the crash happens after real
	// commits, not before the first one.
	half := len(ms) / 2
	e.produceMessages(ms[:half])
	e.waitCommittedToEnd(30 * time.Second)
	// Second half: A crashes partway through it.
	e.produceMessages(ms[half:])
	if err := a.wait(t, 30*time.Second); !errors.Is(err, errCrashed) {
		t.Fatalf("instance A: want simulated crash, got %v", err)
	}

	cfgB := e.config()
	cfgB.Transactional, cfgB.TransactionalID = cfgA.Transactional, cfgA.TransactionalID
	b := e.start(cfgB, rulesOnly())
	e.waitCommittedToEnd(30 * time.Second)
	if err := b.stop(t); err != nil {
		t.Fatalf("instance B: %v", err)
	}
	return e.checkVerdicts(ms, e.readAll(e.out))
}

// At-least-once: a crash between producing verdicts and committing their
// offsets means those messages are processed again. Every message must end
// up with a verdict, and any repeat must be byte-identical to the first.
func TestCrashMidBatchThenRestart_EveryMessageGetsOneVerdict(t *testing.T) {
	e := newEnv(t, 3)
	ms := testMessages(600, 30)
	rep := crashThenRestart(t, e, ms, nil)
	if len(rep.missing) > 0 || len(rep.conflicts) > 0 {
		t.Fatalf("missing %d %v, conflicting %d %v", len(rep.missing), rep.missing, len(rep.conflicts), rep.conflicts)
	}
	t.Logf("%d messages, %d distinct verdicts, %d identical redelivered duplicates", len(ms), len(rep.byID), rep.duplicates)
}

// The same crash test, with the bug of committing the offset before the
// verdict is produced. The crash then loses verdicts, and the test's check
// catches it. If this test ever passes, the crash test above proves nothing.
func TestCrashTestFailsIfOffsetsAreCommittedBeforeProducing(t *testing.T) {
	e := newEnv(t, 3)
	ms := testMessages(300, 30)
	rep := crashThenRestart(t, e, ms, func(c *Config) { c.unsafeCommitBeforeProduce = true })
	if len(rep.missing) == 0 {
		t.Fatal("committing before producing lost nothing: the crash test can't detect the bug")
	}
	t.Logf("as expected, the bug lost %d verdicts: %v", len(rep.missing), rep.missing)
}

// Transactions: the crashed instance's open transaction is aborted when B
// starts with the same transactional ID, so a read_committed reader sees
// exactly one verdict record per message, with no duplicates at all.
func TestTransactions_CrashThenRestart_ExactlyOneVerdictRecord(t *testing.T) {
	e := newEnv(t, 3)
	ms := testMessages(600, 30)
	rep := crashThenRestart(t, e, ms, func(c *Config) {
		c.Transactional, c.TransactionalID = true, "txn-"+e.group
	})
	if len(rep.missing) > 0 || len(rep.conflicts) > 0 || rep.duplicates > 0 {
		t.Fatalf("missing %d, conflicting %d, duplicates %d", len(rep.missing), len(rep.conflicts), rep.duplicates)
	}
}

// Two instances join and leave while messages keep arriving. Revoked
// partitions are drained and committed before they move, so every message
// gets a verdict and none is processed twice.
func TestRebalanceWithConsumersJoiningAndLeavingUnderLoad(t *testing.T) {
	e := newEnv(t, 6)
	ms := testMessages(3000, 60)

	var produced sync.WaitGroup
	produced.Add(1)
	go func() { // ~1000 msg/s for 3 s
		defer produced.Done()
		for i := 0; i < len(ms); i += 50 {
			e.produceMessages(ms[i:min(i+50, len(ms))])
			time.Sleep(50 * time.Millisecond)
		}
	}()

	clf := &classify.Classifier{Rules: classify.DefaultRules(), Model: &classify.FakeModel{Jitter: 5 * time.Millisecond}, Budget: 100 * time.Millisecond}
	a := e.start(e.config(), clf)
	time.Sleep(700 * time.Millisecond)
	b := e.start(e.config(), clf) // B joins: A gives up some partitions
	time.Sleep(700 * time.Millisecond)
	waitUntil(t, 10*time.Second, "B to own partitions", func() bool { return b.p.assignedCount() > 0 })
	if err := a.stop(t); err != nil { // A leaves: B takes everything
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	a2 := e.start(e.config(), clf) // A comes back
	time.Sleep(500 * time.Millisecond)
	waitUntil(t, 10*time.Second, "A2 to own partitions", func() bool { return a2.p.assignedCount() > 0 })
	if err := b.stop(t); err != nil { // B leaves: A2 takes everything
		t.Fatal(err)
	}
	produced.Wait()
	e.waitCommittedToEnd(30 * time.Second)
	if err := a2.stop(t); err != nil {
		t.Fatal(err)
	}

	rep := e.checkVerdicts(ms, e.readAll(e.out))
	if len(rep.missing) > 0 || len(rep.conflicts) > 0 || rep.duplicates > 0 {
		t.Fatalf("missing %d, conflicting %d, duplicates %d", len(rep.missing), len(rep.conflicts), rep.duplicates)
	}
}

// panicky crashes on chosen messages: always for "poison-*", once for "flaky-*".
type panicky struct {
	Classifier
	flaked sync.Map
}

func (p *panicky) Classify(ctx context.Context, m classify.Message) classify.Verdict {
	if strings.HasPrefix(m.ID, "poison-") {
		panic("classifier bug triggered by " + m.ID)
	}
	if strings.HasPrefix(m.ID, "flaky-") {
		if _, seen := p.flaked.LoadOrStore(m.ID, true); !seen {
			panic("transient classifier failure")
		}
	}
	return p.Classifier.Classify(ctx, m)
}

func TestPoisonMessagesGoToTheDLQAndThePartitionKeepsFlowing(t *testing.T) {
	e := newEnv(t, 1) // one partition: poison sits in front of the good messages
	good := testMessages(100, 5)
	var recs []*kgo.Record
	for i, m := range good {
		switch i {
		case 10:
			recs = append(recs, &kgo.Record{Key: []byte("c0"), Value: []byte(`{not json`)})
		case 20:
			recs = append(recs, record(classify.Message{ID: "poison-1", ConversationID: "c0", Text: "hi"}))
		case 30:
			flaky := classify.Message{ID: "flaky-1", ConversationID: "c0", Text: "hi"}
			recs = append(recs, record(flaky))
			good = append(good, flaky)
		}
		recs = append(recs, record(m))
	}
	e.produce(recs...)

	r := e.start(e.config(), &panicky{Classifier: rulesOnly()})
	e.waitCommittedToEnd(30 * time.Second)
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}

	rep := e.checkVerdicts(good, e.readAll(e.out))
	if len(rep.missing) > 0 || len(rep.byID) != len(good) {
		t.Fatalf("missing verdicts %v (got %d of %d)", rep.missing, len(rep.byID), len(good))
	}
	dlq := e.readAll(e.dlq)
	if len(dlq) != 2 {
		t.Fatalf("want 2 DLQ records, got %d", len(dlq))
	}
	header := func(r *kgo.Record, k string) string {
		for _, h := range r.Headers {
			if h.Key == k {
				return string(h.Value)
			}
		}
		return ""
	}
	if r0 := dlq[0]; string(r0.Value) != `{not json` || header(r0, "attempts") != "1" || !strings.Contains(header(r0, "error"), "malformed") {
		t.Errorf("unparseable record: value %q headers %v", r0.Value, r0.Headers)
	}
	if r1 := dlq[1]; header(r1, "attempts") != "3" || !strings.Contains(header(r1, "error"), "panic") || header(r1, "source.offset") != "21" {
		t.Errorf("poison record: headers %v", r1.Headers)
	}
	if got := testutil.ToFloat64(r.p.m.dlq.WithLabelValues("classifier")); got != 1 {
		t.Errorf("dlq metric = %v", got)
	}
}

// The model is far slower than the budget. Every message must still get a
// rules verdict marked degraded, and latency must stay inside the SLO.
func TestSlowModelGivesDegradedVerdictsAndTheSLOHolds(t *testing.T) {
	e := newEnv(t, 4)
	ms := testMessages(2000, 50)
	lat := &latencies{}
	cfg := e.config()
	cfg.ObserveLatency = lat.observe
	clf := &classify.Classifier{Rules: classify.DefaultRules(), Model: &classify.FakeModel{Delay: 2 * time.Second}, Budget: 50 * time.Millisecond}
	r := e.start(cfg, clf)
	waitUntil(t, 10*time.Second, "assignment", func() bool { return r.p.assignedCount() > 0 })

	for i := 0; i < len(ms); i += 20 { // 400 msg/s for 5 s
		e.produceMessages(ms[i : i+20])
		time.Sleep(50 * time.Millisecond)
	}
	waitUntil(t, 30*time.Second, "all verdicts", func() bool { return lat.count() == len(ms) })
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}

	rep := e.checkVerdicts(ms, e.readAll(e.out))
	degraded, blocked := 0, 0
	for _, v := range rep.byID {
		switch {
		case v.Degraded && v.DegradedReason == "model_timeout":
			degraded++
		case v.Decision == classify.Block: // rules block skips the model
			blocked++
		}
	}
	if len(rep.missing) > 0 || degraded+blocked != len(ms) {
		t.Fatalf("missing %d; degraded %d + blocked %d != %d", len(rep.missing), degraded, blocked, len(ms))
	}
	p50, p99 := lat.percentile(0.50), lat.percentile(0.99)
	t.Logf("400 msg/s, model 2s vs budget 50ms: %d degraded, p50 %v, p99 %v", degraded, p50, p99)
	if p99 > 250*time.Millisecond {
		t.Fatalf("SLO broken: p99 %v > 250ms", p99)
	}
}

// Classification finishes out of order (random model latency), but each
// conversation's verdicts must come out in the order its messages went in.
func TestOrderingPerConversation(t *testing.T) {
	rep, err := runOrdering(t, func(*Config) {})
	if err != nil {
		t.Fatal(err)
	}
	t.Log(rep)
}

// And the check catches it when verdicts are emitted as they complete.
func TestOrderingTestFailsIfVerdictsAreEmittedInCompletionOrder(t *testing.T) {
	_, err := runOrdering(t, func(c *Config) { c.unsafeEmitInCompletionOrder = true })
	if err == nil {
		t.Fatal("unordered emission went unnoticed: the ordering test can't detect the bug")
	}
	t.Logf("as expected: %v", err)
}

func runOrdering(t *testing.T, mutate func(*Config)) (string, error) {
	e := newEnv(t, 3)
	ms := testMessages(900, 15)
	e.produceMessages(ms)
	cfg := e.config()
	mutate(&cfg)
	clf := &classify.Classifier{Rules: classify.DefaultRules(), Model: &classify.FakeModel{Jitter: 20 * time.Millisecond}, Budget: time.Second}
	r := e.start(cfg, clf)
	e.waitCommittedToEnd(30 * time.Second)
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}

	last := map[string]int{}               // conversation -> last seq seen
	for _, rec := range e.readAll(e.out) { // records come back in partition order
		id := string(rec.Key) // "c<conv>-<seq>"
		conv, seqStr, _ := strings.Cut(id, "-")
		seq, _ := strconv.Atoi(seqStr)
		if prev, ok := last[conv]; ok && seq <= prev {
			return "", errors.New("conversation " + conv + ": verdict for seq " + seqStr + " after seq " + strconv.Itoa(prev))
		}
		last[conv] = seq
	}
	if len(last) != 15 {
		return "", errors.New("not every conversation got verdicts")
	}
	return "900 verdicts over 15 conversations, all in order", nil
}

// concurrencyMeter wraps a classifier and records the most calls at once.
type concurrencyMeter struct {
	Classifier
	now, peak atomic.Int64
}

func (c *concurrencyMeter) Classify(ctx context.Context, m classify.Message) classify.Verdict {
	n := c.now.Add(1)
	defer c.now.Add(-1)
	for p := c.peak.Load(); n > p && !c.peak.CompareAndSwap(p, n); p = c.peak.Load() {
	}
	return c.Classifier.Classify(ctx, m)
}

func TestBackpressurePausesFetchingWhenTheWindowIsFull(t *testing.T) {
	e := newEnv(t, 1)
	ms := testMessages(400, 10)
	e.produceMessages(ms)
	cfg := e.config()
	cfg.Window = 16
	meter := &concurrencyMeter{Classifier: &classify.Classifier{Rules: classify.DefaultRules(),
		Model: &classify.FakeModel{Delay: 20 * time.Millisecond}, Budget: time.Second}}
	r := e.start(cfg, meter)
	e.waitCommittedToEnd(30 * time.Second)
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	pauses := testutil.ToFloat64(r.p.m.pauses)
	t.Logf("window 16: %v pauses, peak concurrent classifications %d", pauses, meter.peak.Load())
	if pauses == 0 {
		t.Fatal("fetching was never paused")
	}
	if peak := meter.peak.Load(); peak > int64(cfg.Window)+1 {
		t.Fatalf("peak concurrency %d exceeds the window %d", peak, cfg.Window)
	}
	if rep := e.checkVerdicts(ms, e.readAll(e.out)); len(rep.missing) > 0 {
		t.Fatalf("missing %v", rep.missing)
	}
}

func TestHealthzReflectsAssignment(t *testing.T) {
	e := newEnv(t, 2)
	p, err := New(e.config(), rulesOnly())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()
	status := func() int {
		resp, err := http.Get(srv.URL + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if s := status(); s != http.StatusServiceUnavailable {
		t.Fatalf("before joining: %d", s)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	waitUntil(t, 15*time.Second, "healthz 200", func() bool { return status() == http.StatusOK })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if s := status(); s != http.StatusServiceUnavailable {
		t.Fatalf("after leaving: %d", s)
	}
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("/metrics: %d", resp.StatusCode)
	}
}
