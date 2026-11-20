// Command stream-safety runs the moderation pipeline.
//
//	stream-safety -brokers localhost:9092                    # rules + fake model
//	stream-safety -brokers localhost:9092 -model http \
//	    -model-url http://localhost:8080/v1 -model-name safety  # e.g. via llm-gateway (key in MODEL_API_KEY)
//	stream-safety -dev                                       # in-process fake Kafka, for trying it out
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/wshuv-o/kafka-realtime-moderation/internal/classify"
	"github.com/wshuv-o/kafka-realtime-moderation/internal/pipeline"
)

func main() {
	var (
		brokers    = flag.String("brokers", "", "comma-separated seed brokers")
		dev        = flag.Bool("dev", false, "start an in-process fake Kafka cluster (kfake) with the three topics")
		partitions = flag.Int("partitions", 6, "partitions per topic in -dev mode")
		group      = flag.String("group", "stream-safety", "consumer group")
		window     = flag.Int("window", 256, "max in-flight records per partition")
		budget     = flag.Duration("budget", 50*time.Millisecond, "time budget for the model stage per message")
		model      = flag.String("model", "fake", "model stage: none, fake or http")
		modelURL   = flag.String("model-url", "http://localhost:8080/v1", "OpenAI-compatible base URL for -model http")
		modelName  = flag.String("model-name", "safety", "model name or route alias for -model http")
		txn        = flag.Bool("transactional", false, "exactly-once mode using Kafka transactions")
		txnID      = flag.String("transactional-id", "", "stable per-instance transactional ID (default: hostname)")
		listen     = flag.String("listen", ":9090", "address for /metrics and /healthz")
	)
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	seeds := strings.Split(*brokers, ",")
	if *dev {
		c, err := kfake.NewCluster(kfake.SeedTopics(int32(*partitions), "messages", "verdicts", "messages.dlq"))
		if err != nil {
			fail(log, err)
		}
		defer c.Close()
		seeds = c.ListenAddrs()
		log.Info("dev cluster started", "brokers", strings.Join(seeds, ","))
	} else if *brokers == "" {
		fail(log, errors.New("-brokers or -dev is required"))
	}

	clf := &classify.Classifier{Rules: classify.DefaultRules(), Budget: *budget}
	switch *model {
	case "none":
	case "fake":
		clf.Model = &classify.FakeModel{}
	case "http":
		clf.Model = &classify.HTTPModel{BaseURL: *modelURL, Model: *modelName, APIKey: os.Getenv("MODEL_API_KEY")}
	default:
		fail(log, fmt.Errorf("unknown -model %q", *model))
	}

	if *txn && *txnID == "" {
		h, _ := os.Hostname()
		*txnID = "stream-safety-" + h
	}
	p, err := pipeline.New(pipeline.Config{
		Brokers: seeds, Group: *group, Window: *window,
		Transactional: *txn, TransactionalID: *txnID, Logger: log,
	}, clf)
	if err != nil {
		fail(log, err)
	}

	srv := &http.Server{Addr: *listen, Handler: p.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "err", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	log.Info("running", "brokers", strings.Join(seeds, ","), "model", *model, "transactional", *txn)
	err = p.Run(ctx) // returns after a graceful drain-and-commit on Ctrl-C
	srv.Close()
	if err != nil {
		fail(log, err)
	}
}

func fail(log *slog.Logger, err error) {
	log.Error("stream-safety", "err", err)
	os.Exit(1)
}
