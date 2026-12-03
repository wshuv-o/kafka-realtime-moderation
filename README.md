# kafka-realtime-moderation

A real-time content-moderation pipeline in Go, on Kafka. It reads user text (chat messages, or prompts sent to a voice or AI product) from a topic, classifies each message, and writes a verdict for every one: `allow`, `flag` for human review, or `block`.

Classifying one message is the easy part. On a stream, the hard questions are about failure:
- the process crashes halfway through a batch;
- a partition moves to another instance mid-stream;
- one message crashes the classifier;
- the model behind the classifier gets slow.

"It's probably fine" isn't an answer for a safety system: a message without a verdict is a message nobody checked. Here each of those cases has a defined outcome, enforced in code, and a test that fails if the outcome changes. Two of those tests switch on a known bug and check that the test catches it.

## How it works

```
producers ──► messages          key = conversation id, so a conversation stays on one partition
                 │
                 │  poll (franz-go consumer group, read_committed, manual commits)
                 ▼
   ┌─ one worker per owned partition ──────────────────────────────────────────────┐
   │  queue ──► classify, up to Window (256) records in flight                     │
   │              │   window full ──► pause fetching this partition                 │
   │              │                   (resume at half full)                         │
   │              ├─ rules: keywords, regexes, PII              (microseconds)      │
   │              ├─ model: only if rules didn't block, within a 50 ms budget       │
   │              │         slow or down ──► rules verdict, marked degraded         │
   │              ├─ classifier panics ──► retry after 10 ms, 20 ms ──► DLQ          │
   │              └─ unparseable ──► DLQ at once (retrying can't help)              │
   │                                                                               │
   │  emit in offset order ──► produce to verdicts (or messages.dlq)                │
   │                           same partition number as the input                  │
   │                           key = message id; idempotent producer, acks=all     │
   │  broker acknowledges ──► tracker marks the offset done                         │
   └───────────────────────────────────────────────────────────────────────────────┘
                 │
                 ▼  every 500 ms, on revoke, and on shutdown:
     ══ COMMIT POINT ══  commit the longest run of done offsets at the front
```

The commit point is the core of the design. An offset is committed only after the broker has acknowledged the verdict for that message, and for every message before it. So whatever happens, Kafka never believes a message was handled when its verdict doesn't exist. The cost is that a crash can cause the same message to be classified twice. The rest of the design makes that repeat harmless.

## What it guarantees

| Guarantee | How | Test (in `internal/pipeline`) |
|---|---|---|
| **No message is lost** (at-least-once). A crash after producing but before committing redelivers the message; it never skips it | `tracker.go` commits only the finished prefix; `worker.emit` marks a record done only in the producer's ack callback | `TestCrashMidBatchThenRestart_EveryMessageGetsOneVerdict` |
| **The crash test can fail.** Committing before producing loses verdicts, and the test catches it | test-only switch `unsafeCommitBeforeProduce` | `TestCrashTestFailsIfOffsetsAreCommittedBeforeProducing` |
| **A redelivered message can't produce a conflicting verdict** | verdict key is the message id; the verdict holds no wall-clock time, so the same message gives the same bytes; the idempotent producer stops retries from writing twice | the crash test: duplicates must be byte-identical |
| **Exactly one verdict record per message**, in transactional mode | `txn.go`: verdicts and offsets commit in one Kafka transaction; a crashed instance's open transaction is aborted when it restarts with the same transactional id | `TestTransactions_CrashThenRestart_ExactlyOneVerdictRecord` |
| **Rebalances lose and repeat nothing** | on revoke: stop taking records, finish and produce what's started (up to 5 s), commit, then let the partition go. `commitMu` stops a periodic commit from landing after the hand-over. Lost partitions are abandoned without committing | `TestRebalanceWithConsumersJoiningAndLeavingUnderLoad`: 2 instances join and leave during 3000 messages; zero missing, zero duplicates |
| **One conversation's verdicts stay in order** | messages are keyed by conversation; classification runs in parallel, but results are emitted in offset order, to the same partition number | `TestOrderingPerConversation` |
| **The ordering test can fail** | test-only switch `unsafeEmitInCompletionOrder` | `TestOrderingTestFailsIfVerdictsAreEmittedInCompletionOrder` |
| **A poison message can't wedge its partition** | panics are recovered, retried with bounded backoff (3 tries), then dead-lettered with the error and attempt count; parse errors go to the DLQ at once | `TestPoisonMessagesGoToTheDLQAndThePartitionKeepsFlowing` |
| **A slow model costs accuracy, never availability** | each model call gets a deadline; on timeout or error the rules verdict is used, marked `degraded` | `TestSlowModelGivesDegradedVerdictsAndTheSLOHolds`: model takes 2 s, budget 50 ms, 400 msg/s |
| **Memory per partition is bounded** | a partition with a full window is paused, not buffered; the poll loop never blocks | `TestBackpressurePausesFetchingWhenTheWindowIsFull` |
| **`/healthz` tells you if the instance is doing work** | 200 only while it owns at least one partition | `TestHealthzReflectsAssignment` |

A model can make a verdict stricter but never relax it. So a message that talks the model into saying "allow" still gets the rules' `flag`. The model sees the message wrapped in tags and is told to treat it as data. Its reply must parse as the requested JSON with a known decision; anything else counts as a model error (`internal/classify`, `TestModelCanEscalateButNeverRelax`, `TestHTTPModel`).

Verdicts contain the PII *types* found (`email`, `phone`, `card`, `secret`), never the values, and never the message text.

## Measured

**Tests.** 26 tests: 16 unit tests (classifier, backoff, offset tracker) and 10 integration tests on kfake. All pass on Windows. All pass with `-race` on Linux (Go 1.25.4, run in WSL locally, before the move to Go 1.27.3; CI runs the go.mod version). From one run:
- crash test: 600 messages, 600 distinct verdicts, 100 redelivered duplicates, all byte-identical;
- unsafe-commit variant: lost 3 verdicts, as it should;
- rebalance test: 3000 messages, 0 missing, 0 duplicates;
- slow-model test: 400 msg/s, model 2 s vs a 50 ms budget, every model-checked verdict `degraded`, p99 55 to 110 ms across runs.

**Latency SLO: p99 under 250 ms from message timestamp to verdict acknowledged, with the fake model.**

Machine and setup:
- Intel i7-10750H (6 cores, 12 threads), 24 GB RAM, Windows 11 Pro, Go 1.25.4 (the SLO runs; tests were re-run on Go 1.27.3 after the upgrade);
- on AC power, normal desktop apps running;
- kfake, the pipeline and the load generator all in one process;
- 6 partitions and a window of 256;
- each run is 20 s, and messages sent in the first 3 s are left out.

Each message's timestamp is its *scheduled* send time. So a stall anywhere, including in the load generator, counts as latency.

| Scenario | Runs | p99, best to worst run | Runs with p99 < 250 ms |
|---|---|---|---|
| 1000 msg/s, fake model (no delay) | 5 | 4.4 ms to 294 ms | 4 of 5 |
| **2000 msg/s, fake model (no delay)** | **15** | **4.2 ms to 1.58 s** | **13 of 15** |
| 5000 msg/s, fake model (no delay) | 5 | 8.8 ms to 561 ms | 4 of 5 |
| 2000 msg/s, fake model 10 ms + 0 to 20 ms | 3 | 31 ms to 134 ms | 3 of 3 |
| 2000 msg/s, model takes 1 s, budget 50 ms (all degraded) | 3 | 54.7 ms to 55.0 ms | 3 of 3 |
| 2000 msg/s, transactional mode | 3 | 5.2 ms to 211 ms | 3 of 3 |

A typical run at 2000 msg/s: p50 3.1 ms, p99 4 to 6 ms. **I can't claim the SLO holds reliably on this setup.** In about one run in six, at every rate I tried, latency jumps to hundreds of milliseconds, or over a second, for a few seconds. I haven't found the cause. What I ruled out:
- **Backpressure:** no partition was paused in these runs.
- **The OS:** a separate probe process saw no stall over 57 ms while the runs went on.
- **Fetch long-polls not waking up:** capping the long-poll at 10 ms didn't remove the stalls. I did once see a fetch wait the full default 5 s on kfake although data had arrived. The pipeline now caps the long-poll at 250 ms, which bounds that case.

The stalls showed up mainly when the model stage is instant. With a model that takes 10 to 30 ms, or one that always times out, runs were flat, with one exception at 134 ms. Because kfake, the pipeline and the load generator share one process, I can't yet tell whether the cause is kfake or my code. The next step is the same load against a real broker. Until then, the honest claim is: it held in 13 of 15 runs at 2000 msg/s.

## Run it

```bash
go test ./...                    # unit tests + integration tests on kfake (in-process fake Kafka)
go test -race ./...              # what CI runs (needs cgo; CI runs it on Linux)
KAFKA_BROKERS=localhost:9092 go test ./internal/pipeline/   # the same integration tests on a real broker

go run ./cmd/loadgen -rate 2000 -duration 20s               # latency at a fixed rate, with kfake
go run ./cmd/stream-safety -dev                              # try it with an in-process cluster
go run ./cmd/stream-safety -brokers localhost:9092           # real Kafka; topics must exist
go run ./cmd/stream-safety -brokers localhost:9092 -model http \
    -model-url http://localhost:8080/v1 -model-name safety   # model stage via llm-gateway; key in MODEL_API_KEY
go run ./cmd/stream-safety -brokers localhost:9092 -transactional -transactional-id moderation-0
```

Topics: `messages`, `verdicts` and `messages.dlq`, all with the same number of partitions. The pipeline checks this at startup and refuses to run otherwise. A verdict goes to the same partition number as its message, which is what keeps a conversation's verdicts in order. Input records carry the conversation id as the key and `{"id", "conversation_id", "text"}` as the value. The `id` must be unique: it's the verdict's key.

Metrics on `:9090/metrics`:
- `stream_safety_e2e_latency_seconds`: histogram, message timestamp to verdict acknowledged;
- `stream_safety_consumer_lag{partition}`: high watermark minus committed offset;
- `stream_safety_verdicts_total{decision}`: its `rate()` is throughput;
- `stream_safety_degraded_total{reason}` and `stream_safety_dlq_total{reason}`;
- `stream_safety_paused_partitions` and `stream_safety_backpressure_pauses_total`;
- `stream_safety_commit_failures_total` and `stream_safety_transactions_aborted_total`.

CI (`.github/workflows/ci.yml`):
- gofmt and `go vet`;
- every test with `-race` on kfake;
- govulncheck, blocking (no reachable vulnerabilities on Go 1.27.4 after updating `klauspost/compress` to v1.20.2 and `x/net` to v0.62.0; Go 1.27.3 was moved to 1.27.4 for GO-2026-6859 in `net/http`);
- a second job that starts Redpanda and runs the integration tests against it, so the kfake results are checked against a real broker.

`secret-scan.yml` runs gitleaks over the whole history.

## Design notes

**Why commit in the ack callback, and only the prefix.** Committing offset N tells Kafka "everything below N is done". Verdicts for one partition are produced in order, but acks can come back out of order, because a DLQ record and a verdict go to different topics. So `tracker` keeps the started offsets in order and commits just past the first unfinished one. Started 10, 11, 12, 13 and finished 10, 12, 13 means commit 11. Commits are batched every 500 ms, not sent per record.

**Why at-least-once is the default and transactions are optional.** At-least-once with idempotent, deterministic output gets you "one verdict per message" for anyone who reads by key (or uses a compacted topic). It keeps the latency of a plain produce. Transactions give exactly one *record* per message to `read_committed` readers, but each poll becomes a transaction: latency includes the whole batch plus a commit, and a slow record holds up its batch. Both modes run in the tests.

**Why rebalances drain instead of dropping work.** Dropping in-flight work on revoke is also correct, because uncommitted records are redelivered. But every rebalance would then create duplicates. Draining (bounded by `DrainTimeout`) means a planned scale-up or deploy creates none, which the rebalance test checks. If the drain times out, unfinished records are abandoned and redelivered: duplicates, never gaps.

**Why pause instead of blocking.** One poll loop serves every partition. If it blocked on one full partition, all of them would stall. Pausing stops fetching for just that partition. A paused partition stays paused across rebalances unless resumed, so partitions are resumed when they're released.

## Limits

- **kfake isn't a real broker.** All local results, including the latency numbers, come from franz-go's in-process fake cluster. The CI `real-broker` job runs the same integration tests on Redpanda, but it hasn't run yet, so nothing here has been checked against a real broker.
- **The latency tail is unexplained** (see Measured). For the same reason, `TestSlowModelGivesDegradedVerdictsAndTheSLOHolds` could fail now and then on a busy machine. It passed in every run I made.
- **At-least-once can still produce a *different* second verdict in one case.** If the first try was `degraded` (model timed out) and the redelivery isn't, the two differ. The later one is strictly better informed. A consumer that keeps the last verdict per key, or a compacted topic, ends up with it. Transactional mode doesn't have this problem.
- **The classifier is a demo, not a safety model.** The keyword and regex lists are deliberately small and tame, and the fake model flags a handful of phrases. The point of this repo is the delivery guarantees around the classifier.
- **No schema registry.** Messages are JSON with a minimal check (`id` must be present). A real deployment would use Avro or Protobuf with a registry, and evolve the verdict schema with it.
- **No circuit breaker on the model stage.** A down model costs each message its full budget (50 ms) before falling back. A breaker, as in `llm-gateway`, would skip the call while the model is known to be down.
- **Ordering is per partition, which is stricter than per conversation.** One slow message holds up the verdicts behind it on its partition. That wait is bounded by the model budget and the retry backoff.
- **One input topic per instance**, and the three topics must have equal partition counts.
- **The simulated crash isn't a process kill.** The test stops producing at a chosen record and closes the client without committing. That's the state a real crash leaves behind, except that the group notices the client left at once instead of after the session timeout.
