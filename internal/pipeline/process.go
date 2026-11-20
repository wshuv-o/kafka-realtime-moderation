package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/wshuv-o/kafka-realtime-moderation/internal/classify"
	"github.com/wshuv-o/kafka-realtime-moderation/internal/retry"
)

// Classifier is what the pipeline needs from the classification stage. The
// real one is *classify.Classifier; tests wrap it to inject crashes.
type Classifier interface {
	Classify(ctx context.Context, m classify.Message) classify.Verdict
}

// output is the one record a consumed record turns into: a verdict, or a
// dead-letter record. Either way it goes to the same partition number as the
// input record (see checkTopics), which keeps per-conversation order.
type output struct {
	rec      *kgo.Record
	verdict  *classify.Verdict // nil for DLQ records
	dlqCause string            // "parse" or "classifier" for DLQ records
}

// process turns one input record into its output record. It never returns
// an error: anything that can't be classified becomes a DLQ record, so a bad
// message can't stop its partition.
func (p *Pipeline) process(ctx context.Context, in *kgo.Record) output {
	msg, err := classify.ParseMessage(in.Value)
	if err != nil {
		// Not retried: the same bytes will fail to parse every time.
		return p.deadLetter(in, "parse", err, 1)
	}

	var v classify.Verdict
	attempts, err := retry.Do(ctx, p.cfg.Retry, func() error {
		var cerr error
		v, cerr = safeClassify(ctx, p.clf, msg)
		return cerr
	})
	if err != nil {
		return p.deadLetter(in, "classifier", err, attempts)
	}

	v.SourcePartition, v.SourceOffset = in.Partition, in.Offset
	body, _ := json.Marshal(v) // a Verdict of strings and ints always marshals
	return output{
		verdict: &v,
		rec: &kgo.Record{
			Topic:     p.cfg.OutputTopic,
			Partition: in.Partition,
			// The key is the message ID. A redelivered message produces a
			// record with the same key (and, with a deterministic classifier,
			// the same bytes), so a compacted topic or a keyed consumer ends
			// up with one verdict per message.
			Key:   []byte(msg.ID),
			Value: body,
		},
	}
}

// safeClassify turns a classifier panic into an error so it can be retried
// and, if it keeps happening, dead-lettered instead of killing the process.
func safeClassify(ctx context.Context, c Classifier, m classify.Message) (v classify.Verdict, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("classifier panic: %v", r)
		}
	}()
	return c.Classify(ctx, m), nil
}

func (p *Pipeline) deadLetter(in *kgo.Record, cause string, err error, attempts int) output {
	return output{
		dlqCause: cause,
		rec: &kgo.Record{
			Topic:     p.cfg.DLQTopic,
			Partition: in.Partition,
			Key:       in.Key,
			Value:     in.Value, // original bytes, so the message can be replayed after a fix
			Headers: []kgo.RecordHeader{
				{Key: "error", Value: []byte(err.Error())},
				{Key: "attempts", Value: []byte(strconv.Itoa(attempts))},
				{Key: "source.topic", Value: []byte(in.Topic)},
				{Key: "source.partition", Value: []byte(strconv.Itoa(int(in.Partition)))},
				{Key: "source.offset", Value: []byte(strconv.FormatInt(in.Offset, 10))},
			},
		},
	}
}

// recordDelivered updates metrics once an output is durably written.
func (p *Pipeline) recordDelivered(in *kgo.Record, out output) {
	lat := time.Since(in.Timestamp)
	p.m.latency.Observe(lat.Seconds())
	if p.cfg.ObserveLatency != nil {
		p.cfg.ObserveLatency(lat)
	}
	if out.verdict == nil {
		p.m.dlq.WithLabelValues(out.dlqCause).Inc()
		return
	}
	p.m.verdicts.WithLabelValues(string(out.verdict.Decision)).Inc()
	if out.verdict.Degraded {
		p.m.degraded.WithLabelValues(out.verdict.DegradedReason).Inc()
	}
}
