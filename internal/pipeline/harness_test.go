package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/wshuv-o/kafka-realtime-moderation/internal/classify"
)

// The integration tests run against an in-process fake cluster (kfake) by
// default. Set KAFKA_BROKERS=host:port to run the same tests against a real
// broker; CI does this with Redpanda.

type env struct {
	t            *testing.T
	brokers      []string
	in, out, dlq string
	group        string
	cl           *kgo.Client // test producer and admin
	adm          *kadm.Client
	real         bool
}

var nonWord = regexp.MustCompile(`[^a-zA-Z0-9]+`)

func newEnv(t *testing.T, partitions int) *env {
	t.Helper()
	e := &env{t: t}
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		e.brokers, e.real = strings.Split(b, ","), true
	} else {
		c, err := kfake.NewCluster(kfake.NumBrokers(3))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		e.brokers = c.ListenAddrs()
	}
	// Unique names, so tests can share one real broker.
	id := fmt.Sprintf("%s-%d", strings.ToLower(nonWord.ReplaceAllString(t.Name(), "-")), rand.IntN(1e6))
	e.in, e.out, e.dlq, e.group = "messages-"+id, "verdicts-"+id, "messages.dlq-"+id, "g-"+id

	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...), kgo.ProducerLinger(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	e.cl, e.adm = cl, kadm.NewClient(cl)
	resp, err := e.adm.CreateTopics(context.Background(), int32(partitions), 1, nil, e.in, e.out, e.dlq)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range resp {
		if r.Err != nil {
			t.Fatalf("create %s: %v", r.Topic, r.Err)
		}
	}
	return e
}

func (e *env) config() Config {
	c := Config{
		Brokers: e.brokers, Group: e.group,
		InputTopic: e.in, OutputTopic: e.out, DLQTopic: e.dlq,
		SessionTimeout: 6 * time.Second, HeartbeatInterval: 200 * time.Millisecond,
		CommitInterval: 100 * time.Millisecond,
	}
	if os.Getenv("STREAM_SAFETY_DEBUG") != "" {
		c.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return c
}

// testMessages makes n messages spread over convs conversations. IDs are
// "c<conv>-<seq>", where seq counts up within a conversation.
func testMessages(n, convs int) []classify.Message {
	texts := []string{"hello there", "you idiot", "verify your account now", "mail me a@b.io", "see you soon", "I will hurt you"}
	ms := make([]classify.Message, n)
	seq := make([]int, convs)
	for i := range ms {
		c := i % convs
		ms[i] = classify.Message{
			ID: fmt.Sprintf("c%d-%d", c, seq[c]), ConversationID: fmt.Sprintf("c%d", c),
			Text: texts[i%len(texts)],
		}
		seq[c]++
	}
	return ms
}

func record(m classify.Message) *kgo.Record {
	b, _ := json.Marshal(m)
	return &kgo.Record{Key: []byte(m.ConversationID), Value: b}
}

func (e *env) produce(recs ...*kgo.Record) {
	e.t.Helper()
	for _, r := range recs {
		r.Topic = e.in
	}
	if err := e.cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) produceMessages(ms []classify.Message) {
	e.t.Helper()
	recs := make([]*kgo.Record, len(ms))
	for i, m := range ms {
		recs[i] = record(m)
	}
	e.produce(recs...)
}

// running is one pipeline instance.
type running struct {
	p      *Pipeline
	cancel context.CancelFunc
	done   chan error
}

func (e *env) start(cfg Config, clf Classifier) *running {
	e.t.Helper()
	p, err := New(cfg, clf)
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{p: p, cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- p.Run(ctx) }()
	e.t.Cleanup(func() { cancel(); <-r.done })
	return r
}

// stop shuts an instance down gracefully and returns Run's error.
func (r *running) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	return r.wait(t, 30*time.Second)
}

func (r *running) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-r.done:
		r.done <- err // keep it for Cleanup
		return err
	case <-time.After(timeout):
		t.Fatal("pipeline did not stop")
		return nil
	}
}

// waitCommittedToEnd waits until the group has committed every input offset.
func (e *env) waitCommittedToEnd(timeout time.Duration) {
	e.t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	for {
		ends, err := e.adm.ListEndOffsets(ctx, e.in)
		committed, cerr := e.adm.FetchOffsets(ctx, e.group)
		if err == nil && cerr == nil {
			behind := 0
			ends.Each(func(o kadm.ListedOffset) {
				c, ok := committed.Lookup(e.in, o.Partition)
				if !ok || c.At < o.Offset {
					behind++
				}
			})
			if behind == 0 {
				return
			}
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("group did not commit to the end of %s within %v", e.in, timeout)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// readAll reads a topic from the start (read_committed) until it has been
// quiet for a while after reaching the end.
func (e *env) readAll(topic string) []*kgo.Record {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...), kgo.ConsumeTopics(topic),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.FetchMaxWait(200*time.Millisecond))
	if err != nil {
		e.t.Fatal(err)
	}
	defer cl.Close()
	var out []*kgo.Record
	quiet := 0
	for quiet < 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		f := cl.PollFetches(ctx)
		cancel()
		if f.NumRecords() == 0 {
			quiet++
			continue
		}
		quiet = 0
		out = append(out, f.Records()...)
	}
	return out
}

// verdictReport checks the output against the input.
type verdictReport struct {
	missing    []string // message IDs with no verdict
	conflicts  []string // message IDs with two different verdicts
	duplicates int      // extra, identical verdict records
	byID       map[string]classify.Verdict
}

func (e *env) checkVerdicts(want []classify.Message, recs []*kgo.Record) verdictReport {
	e.t.Helper()
	rep := verdictReport{byID: map[string]classify.Verdict{}}
	raw := map[string]string{}
	for _, r := range recs {
		id := string(r.Key)
		var v classify.Verdict
		if err := json.Unmarshal(r.Value, &v); err != nil || v.MessageID != id {
			e.t.Fatalf("bad verdict record %q: %s", id, r.Value)
		}
		if v.SourcePartition != r.Partition {
			e.t.Fatalf("verdict for %s on partition %d, message was on %d", id, r.Partition, v.SourcePartition)
		}
		if prev, ok := raw[id]; ok {
			if prev != string(r.Value) {
				rep.conflicts = append(rep.conflicts, id)
			} else {
				rep.duplicates++
			}
			continue
		}
		raw[id] = string(r.Value)
		rep.byID[id] = v
	}
	for _, m := range want {
		if _, ok := raw[m.ID]; !ok {
			rep.missing = append(rep.missing, m.ID)
		}
	}
	slices.Sort(rep.missing)
	return rep
}

// latencies collects ObserveLatency calls.
type latencies struct {
	mu sync.Mutex
	d  []time.Duration
}

func (l *latencies) observe(d time.Duration) { l.mu.Lock(); l.d = append(l.d, d); l.mu.Unlock() }

func (l *latencies) percentile(q float64) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := slices.Clone(l.d)
	slices.Sort(s)
	if len(s) == 0 {
		return 0
	}
	return s[max(0, int(math.Ceil(q*float64(len(s))))-1)] // nearest-rank
}

func (l *latencies) count() int { l.mu.Lock(); defer l.mu.Unlock(); return len(l.d) }

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func rulesOnly() Classifier { return &classify.Classifier{Rules: classify.DefaultRules()} }
