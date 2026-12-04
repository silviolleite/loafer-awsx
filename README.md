# loafer-awsx

[![Go Reference](https://pkg.go.dev/badge/github.com/silviolleite/loafer-awsx.svg)](https://pkg.go.dev/github.com/silviolleite/loafer-awsx)
[![CI](https://github.com/silviolleite/loafer-awsx/actions/workflows/ci.yml/badge.svg)](https://github.com/silviolleite/loafer-awsx/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/silviolleite/loafer-awsx)](go.mod)
[![License](https://img.shields.io/github/license/silviolleite/loafer-awsx)](LICENSE)

> A modern, idiomatic Go library for AWS SQS/SNS message processing, built on
> `aws-sdk-go-v2` with generic type-safe handlers, a composable middleware
> pipeline, first-class `log/slog` logging, and built-in Prometheus and
> OpenTelemetry observability.

`loafer-awsx` organizes message processing into small, single-responsibility
packages you can compose: build an AWS connection, declare routes, wrap them in
a broker, and publish events with a producer. Everything is configured through
functional options, and every component accepts the standard library
`*slog.Logger` directly, no custom logger interface.

- **Module:** `github.com/silviolleite/loafer-awsx`
- **Minimum Go version:** Go 1.27.4 or later
- **AWS SDK:** `aws-sdk-go-v2` (SQS + SNS + EventBridge Scheduler)

---

## Table of Contents

1. [Architecture](#architecture)
   - [Context Diagram](#context-diagram)
   - [Container Diagram](#container-diagram)
2. [Installation](#installation)
3. [Quickstart](#quickstart)
4. [Examples](#examples)
5. [Configuration Reference](#configuration-reference)
6. [Client constructors](#client-constructors)
7. [IAM permissions](#iam-permissions)
8. [Scheduled Retry (FIFO)](#scheduled-retry-fifo)
9. [Batched deletes](#batched-deletes)
10. [Flow control](#flow-control)
11. [Benchmarks](#benchmarks)
12. [Acknowledgements](#acknowledgements)
13. [License](#license)

---

## Architecture

`loafer-awsx` is a library, not a service. Your application imports it, wires
routes and a broker, and processes messages from AWS SQS while optionally
publishing to AWS SNS. The library also exposes Prometheus metrics and
OpenTelemetry spans for observability.

Diagram conventions, shared by every diagram in this README: rounded boxes are
your application code, rectangles are `loafer-awsx` components, cylinders are SQS
queues, hexagons are other AWS services, and parallelograms are observability
backends. Solid arrows are calls made by your code or the library; dashed arrows
are calls AWS makes on its own. The sequence diagram under
[Scheduled Retry](#scheduled-retry-fifo) uses the same arrow convention.

### Context Diagram

```mermaid
%%{init: {"theme": "neutral"}}%%
flowchart LR
    accTitle: loafer-awsx context diagram
    accDescr: Your application uses loafer-awsx, which consumes SQS queues, publishes to SNS topics, schedules retries in EventBridge Scheduler, and optionally records Prometheus metrics and OpenTelemetry spans.

    app([Your application])
    loafer[loafer-awsx]
    sqs[(SQS queues)]
    sns{{SNS topics}}
    ebs{{EventBridge Scheduler}}
    prom[/Prometheus/]
    otel[/OpenTelemetry/]

    app -->|routes, handlers, publish| loafer
    loafer -->|receive / delete / change visibility| sqs
    loafer -->|publish| sns
    loafer -->|Scheduled model: create one-time schedule| ebs
    ebs -.->|at fire time: re-publish| sqs
    loafer -->|"optional Metrics middleware:<br/>registers collectors, your app exposes them"| prom
    loafer -->|"optional OTel middleware:<br/>starts spans, your TracerProvider exports them"| otel
```

### Container Diagram

The broker orchestrates one consumer per route: each `Route` binds a queue to a
handler, and its `Consumer` runs a worker pool that polls the matching SQS queue.
Publishing runs alongside through the `producer`.

```mermaid
%%{init: {"theme": "neutral"}}%%
flowchart TB
    accTitle: loafer-awsx container diagram
    accDescr: The broker runs one consumer per Visibility-model route; Scheduled-model routes run a consumer built directly with consumer.New. Each consumer works against its SQS queue; Scheduled consumers also create EventBridge schedules and publish exhausted messages to a DLQ. The producer publishes to SNS.

    app([Your application])
    broker[Broker]
    producer[Producer]

    subgraph routeVis[Route: Visibility retry model]
        consumerVis[Consumer + workers]
    end
    subgraph routeSched[Route: Scheduled retry model]
        consumerSched[Consumer + workers]
    end

    sqsVis[(SQS queue<br/>standard or FIFO)]
    sqsEntry[(SQS FIFO Entry_Queue)]
    dlq[(SQS DLQ)]
    dlqVis[(SQS DLQ<br/>redrive target)]
    sns{{SNS topic}}
    ebs{{EventBridge Scheduler}}

    app -->|broker.New| broker
    app -->|"consumer.New + WithSchedulerClient"| routeSched
    app -->|producer.New| producer
    broker -->|one consumer per route| routeVis

    consumerVis -->|receive / delete / change visibility| sqsVis
    sqsVis -.->|"redrive policy:<br/>maxReceiveCount reached"| dlqVis
    consumerSched -->|receive / delete / change visibility| sqsEntry
    consumerSched -->|retry: create one-time schedule| ebs
    ebs -.->|"at fire time: re-publish<br/>with retry_count = next"| sqsEntry
    consumerSched -->|exhausted: send message| dlq

    producer -->|publish / publish batch| sns
```

Cross-cutting packages support this pipeline: `conn` builds the shared
`aws.Config`, `middleware` wraps each route handler (global middleware outermost,
route middleware innermost), `typed` adds generic type-safe handlers and
producers, `idgen` generates FIFO IDs, and `logger` supplies the `*slog.Logger`
used throughout.

**Package responsibilities at a glance:**

| Package | Responsibility |
| --- | --- |
| `conn` | Factory for an `aws.Config` (region, credentials, endpoint, profile, retry). |
| `client` | Constructors that turn an `aws.Config` into SQS/SNS/Scheduler clients with construction-time connectivity validation. |
| `logger` | Constructors for the standard library `*slog.Logger` (stdout + no-op). |
| `middleware` | `Handler`, `Middleware`, `Chain`, and built-in Recovery, Logging, Metrics, OTel. |
| `router` | Immutable `Route` value object binding a queue to a handler and options. |
| `consumer` | SQS polling loop, worker-pool dispatch, visibility management, DLQ observability. |
| `broker` | Lifecycle orchestrator that runs one consumer per route with graceful shutdown. |
| `producer` | SNS single and batch publish for standard and FIFO topics. |
| `typed` | Generic, type-safe handlers and producers via `Codec[T]`. |
| `idgen` | `MessageGroupId` / `MessageDeduplicationId` generation strategies. |
| `errors` | Sentinel errors matchable with `errors.Is`. |

---

## Installation

Requires Go 1.27.4 or later.

```bash
go get github.com/silviolleite/loafer-awsx
```

Then import the packages you need, for example:

```go
import (
    "github.com/silviolleite/loafer-awsx/broker"
    "github.com/silviolleite/loafer-awsx/conn"
    "github.com/silviolleite/loafer-awsx/logger"
    "github.com/silviolleite/loafer-awsx/router"
    "github.com/silviolleite/loafer-awsx/producer"
)
```

---

## Quickstart

A typical setup builds a shared AWS config with `conn.New`, binds queue names to
handlers with `router.New`, hands the routes to a `broker`, and calls
`broker.Run` (which blocks until the context is canceled, then drains in-flight
messages). Publishing works the same way: create a `producer` and call `Publish`
or `PublishBatch`.

For complete, runnable programs covering the consumer, producer, FIFO, typed,
and middleware setups, see the [`examples/`](./examples) directory and its
[README](./examples/README.md).

---

## Examples

Runnable, self-contained programs live in the [`examples/`](./examples)
directory, wired to run locally against [MiniStack](https://ministack.org)
with infrastructure provisioned by Terraform. See
[`examples/README.md`](./examples/README.md) for setup and run instructions
(`make up`, `make provision`, `make run-basic`, and friends).

| Example | Directory | What it shows |
| --- | --- | --- |
| Basic | [`examples/basic/`](./examples/basic) | Standard SQS queue consumption with a simple handler. |
| FIFO | [`examples/fifo/`](./examples/fifo) | Ordered consumption in `PerGroupID` mode with custom group fields. |
| Typed | [`examples/typed/`](./examples/typed) | Generic type-safe handling via `typed.WrapHandler` + `typed.JSONCodec`. |
| Middleware | [`examples/middleware/`](./examples/middleware) | Recovery, logging, Prometheus metrics, and OpenTelemetry tracing. |
| Producer | [`examples/producer/`](./examples/producer) | Single and batch publishing to standard and FIFO SNS topics. |

---

## Configuration Reference

Every component is configured through functional options following the same
pattern: pass `With*` options to each package's `New` constructor, which
validates them and rejects invalid values at construction time with a
descriptive error rather than accepting them silently. Option failures wrap
`errors.ErrInvalidOption`, and each package exposes its own sentinel errors
(matchable with `errors.Is`) for missing required inputs.

For the full, always-current list of options, signatures, defaults, and
sentinel errors for every package, see the Go Reference linked by the badge at
the top of this README. The notes below cover the conceptual behaviors that are
easy to miss from signatures alone.

- **`conn`** builds the shared `aws.Config` (region, credentials, endpoint,
  profile, retry). Region is required.
- **`router`** declares an immutable `Route` binding a queue to a handler, with
  options for worker-pool size, receive batching, long-poll wait, visibility
  timeout and extension limit, run mode, route middleware, DLQ
  observability, batched deletes (`WithDeleteBatch()`, see
  [Batched deletes](#batched-deletes)), and flow control (`WithPrefetch(n)`,
  `WithPollers(n)`, see [Flow control](#flow-control)).
- **`consumer`** and **`broker`** run the polling loop and orchestrate one
  consumer per route; both accept a `*slog.Logger`, a retry timeout, and
  middleware, and the broker adds a shutdown timeout.
- **`producer`** publishes to SNS (single and batch), with optional
  auto-generation of FIFO IDs.
- **`typed`**, **`idgen`**, **`middleware`**, **`logger`**, and **`errors`**
  provide generic type-safe handlers/producers, FIFO ID generation strategies,
  the middleware primitives and built-ins, `*slog.Logger` constructors, and the
  sentinel error set respectively.

**Run modes** (`router.Mode`): `Parallel` hands each message to whichever worker
is free next; `PerGroupID` keeps at most one message per group (the
`MessageGroupId` plus any custom group fields) running at a time, in receive
order, and lets any free worker take any group that is ready. See
[Flow control](#flow-control).

**Middleware ordering:** broker-level (global) middleware is applied outermost
and route-level middleware innermost (closest to the handler).

**DLQ observability** (`router.WithDLQ`) is **observe-only**. It does **not**
take a target ARN, and the library never moves, publishes, or deletes messages
for DLQ purposes. AWS SQS performs the actual redrive natively via the source
queue's redrive policy. The `maxReceiveCount` you pass must mirror that policy;
it is used only to detect when a message is exhausted so the consumer can emit
an Error log, the `loafer_messages_dlq_total` metric, and the optional `OnDLQ`
callback, while leaving the message in the queue.

**Logging:** the library uses the concrete `*slog.Logger` type everywhere and
defines **no** custom logger interface. This works without any adapter because
the extension point in `slog` is not the `*slog.Logger` type but the
`slog.Handler` interface it wraps. A `*slog.Logger` is just a thin struct that
delegates every record to its `slog.Handler`, and you build one with
`slog.New(handler)`. Any handler that implements `slog.Handler` therefore plugs
in directly:

```go
import (
    "log/slog"

    "go.uber.org/zap"
    "go.uber.org/zap/exp/zapslog" // zap's official slog bridge
)

zapLogger, _ := zap.NewProduction()
handler := zapslog.NewHandler(zapLogger.Core()) // implements slog.Handler
log := slog.New(handler)                        // -> *slog.Logger

broker.WithLogger(log) // accepted directly, no adapter
```

For backends without an official `slog` bridge (for example zerolog), any
third-party or hand-written `slog.Handler` works the same way. The translation
to the underlying backend happens inside the handler, so the library never needs
a logger adapter of its own.

---

## Client constructors

The `client` package turns an `aws.Config` (produced by `conn.New`) into the
service clients the rest of the library consumes, so your application never has
to import the AWS SDK for Go v2 service packages (`sqs`, `sns`, `scheduler`)
directly:

- **`client.NewSQS(ctx, cfg, opts...)`** returns a client for the broker and
  consumer.
- **`client.NewSNS(ctx, cfg, opts...)`** returns a client for the producer.
- **`client.NewScheduler(ctx, cfg, opts...)`** returns a client for the
  Scheduled Retry path (wired through `consumer.WithSchedulerClient`).

Each constructor validates connectivity **during construction**: before
returning, it issues a lightweight, read-only request (the "Ping") to confirm
the client can reach its AWS service with valid credentials, failing fast if it
cannot. The validation uses a dedicated timeout and retry budget that are
independent of the request retry policy carried by the `aws.Config` (defaults:
`3s` timeout, `2` retries).

Three functional options tune this behavior:

- **`WithPingTimeout(d)`** overrides the total time budget for connectivity
  validation (including retries). The duration must be positive.
- **`WithPingRetryLimit(n)`** overrides the number of retries performed beyond
  the initial attempt.
- **`WithoutConnectivityCheck()`** disables the connectivity validation
  entirely. Use it when the credentials lack the read-only permission the Ping
  requires, or to construct a client offline.

The existing Go Reference badge at the top of this README covers the full
signatures, defaults, and sentinel errors.

---

## IAM permissions

Each constructor's connectivity validation (Ping) issues an additional
read-only request beyond the operations the client uses at runtime, so the
caller's credentials need the Ping permission too — unless the check is disabled
with `WithoutConnectivityCheck()`. The tables below list the complete set of
permissions each client requires.

### SQS client (`client.NewSQS`, used by broker and consumer)

| Action | Required by | Notes |
| --- | --- | --- |
| `sqs:ReceiveMessage` | Runtime (consumer poll) | On the Entry_Queue. |
| `sqs:DeleteMessage` | Runtime | On the Entry_Queue. Also authorizes `DeleteMessageBatch` (used by `router.WithDeleteBatch()`); no extra permission is needed. |
| `sqs:ChangeMessageVisibility` | Runtime | Visibility extensions, backoff, and shutdown release. Also authorizes `ChangeMessageVisibilityBatch`, which the consumer uses when the client supports it; no extra permission is needed. |
| `sqs:GetQueueUrl` | Runtime | Resolve the queue URL from its name. |
| `sqs:SendMessage` | Runtime (Scheduled Retry only) | On the DLQ, to publish exhausted messages. |
| `sqs:ListQueues` | Construction (Ping) | Account-level; omit only if the check is disabled. |

### SNS client (`client.NewSNS`, used by producer)

| Action | Required by | Notes |
| --- | --- | --- |
| `sns:Publish` | Runtime | Covers both `Publish` and `PublishBatch`, on the target topic(s). |
| `sns:ListTopics` | Construction (Ping) | Account-level; omit only if the check is disabled. |

### EventBridge Scheduler client (`client.NewScheduler`, used by consumer Scheduled Retry)

| Action | Required by | Notes |
| --- | --- | --- |
| `scheduler:CreateSchedule` | Runtime | Create the one-time retry schedule. |
| `iam:PassRole` | Runtime | On the execution role passed via `WithSchedulerIdentity`. |
| `scheduler:ListSchedules` | Construction (Ping) | Omit only if the check is disabled. |

The **execution role** assumed by EventBridge Scheduler (the second argument to
`WithSchedulerIdentity`) is separate from the caller's credentials and needs
`sqs:SendMessage` on the Entry_Queue plus a trust policy allowing
`scheduler.amazonaws.com` to assume it.

> Because the Ping uses account-level `List*` permissions that scoped
> credentials may not grant, callers with least-privilege policies can either
> add the `List*` action or construct with `WithoutConnectivityCheck()`.

---

## Scheduled Retry (FIFO)

The FIFO consumption path supports two per-route retry models, selected with
`router.WithRetryModel` (or the `router.WithScheduledRetry` shortcut):

| Model | Constant | Behavior |
| --- | --- | --- |
| Visibility (default) | `router.VisibilityRetryModel` | A failed message stays in the queue and its visibility timeout is extended until it succeeds or AWS SQS redrives it natively. This blocks the `MessageGroupId` until the message resolves. |
| Scheduled | `router.ScheduledRetryModel` | The consumer owns the whole retry lifecycle: on failure it schedules a delayed re-publish through AWS EventBridge Scheduler and deletes the original message so the `MessageGroupId` is unblocked immediately. |

When no retry model is configured a route uses `VisibilityRetryModel`, so
existing routes are unchanged. Selecting the Scheduled model on one route never
affects routes that use the Visibility model, and no scheduler client is
constructed or required unless a route opts in.

Under the Scheduled model, when a handler fails (returns an error **or** requests
backoff) the consumer reads a `retry_count` message attribute (default `0`),
computes `next = current + 1`, and either:

- **Schedules a retry** when `next <= MaxRetryCount`: it creates a one-time
  EventBridge Scheduler schedule that re-publishes the message to the queue after
  the computed backoff, then deletes the original.
- **Publishes to the DLQ** when `next > MaxRetryCount`: it sends the message to
  the configured DLQ, then deletes the original.

On success the message is simply deleted. The library performs **no** success-side
publishing; whether success means publishing to a topic, calling an API, or doing
nothing is the handler's responsibility.

### Architecture

```mermaid
sequenceDiagram
    accTitle: Scheduled Retry message lifecycle
    accDescr: A producer publishes to an SNS FIFO topic that delivers to the Entry_Queue. The consumer receives the message and runs the handler. On success it deletes the message. On a failure within MaxRetryCount it creates a one-time EventBridge schedule, then deletes the original; the schedule later re-publishes the message to the Entry_Queue. Beyond MaxRetryCount it sends the message to the DLQ, then deletes the original. If the schedule or the DLQ send fails, the original stays in the queue and is redelivered after its visibility timeout.

    participant prod as Producer service<br/>(e.g. Checkout)
    participant sns as SNS FIFO topic<br/>order_created.fifo
    participant entry as Entry_Queue (SQS FIFO)<br/>inventory_order_created.fifo
    participant worker as loafer-awsx consumer
    participant ebs as EventBridge Scheduler
    participant dlq as DLQ (SQS FIFO)<br/>inventory_order_created_dlq.fifo

    prod->>sns: 1. Publish event
    sns--)entry: 2. Deliver (raw message delivery)
    worker->>entry: 3. ReceiveMessage (batch)
    worker->>worker: Run middleware chain and handler

    alt Handler succeeds
        worker->>entry: 5. DeleteMessage
    else Error or backoff, next = retry_count + 1 ≤ MaxRetryCount
        worker->>ebs: 4a. CreateSchedule (one-time, fires after backoff)
        alt Schedule created
            worker->>entry: 5. DeleteMessage (frees the MessageGroupId)
            ebs--)entry: 6. At fire time: re-publish with retry_count = next
            Note over worker,entry: The cycle repeats from step 3
        else CreateSchedule fails
            Note over worker,entry: Original kept, redelivered after its visibility timeout
        end
    else Error or backoff, next > MaxRetryCount
        worker->>dlq: 4b. SendMessage (retry_count = next)
        alt Sent to the DLQ
            worker->>entry: 5. DeleteMessage
        else SendMessage fails
            Note over worker,entry: Original kept, redelivered after its visibility timeout
        end
    end
```

**Why this architecture.** A FIFO queue guarantees ordering within a
`MessageGroupId` by delivering the group's messages one at a time. That guarantee
turns a single poison or transiently failing message into a *head-of-line block*:
under the default Visibility model the failed message stays in the queue and its
visibility timeout is extended, so every later message sharing its group waits
behind it until it finally succeeds or SQS redrives it. For a busy group, one bad
message can stall a whole stream of otherwise healthy work.

The Scheduled Retry model breaks that coupling by moving the wait *out of the
queue*. On failure the consumer hands the retry to EventBridge Scheduler (step
4a) and, once the schedule exists, deletes the original message (step 5). The
`MessageGroupId` is unblocked right away, so the next message in the group is
processed while the failed one waits — off-queue — for its backoff to elapse.
When the schedule fires, EventBridge Scheduler re-publishes the message to the
same Entry_Queue with an incremented `retry_count` (step 6), and the cycle
repeats until the message either succeeds or exceeds `MaxRetryCount` and is
routed straight to the DLQ (step 4b). If creating the schedule or publishing to
the DLQ fails, the original is not deleted and is redelivered after its
visibility timeout.

**Why it is efficient.**

- **Group liveness:** a failing message no longer blocks its group. Throughput of
  a group is bounded by its healthy messages, not by its slowest failure.
- **No worker is held during backoff:** the delay lives in EventBridge Scheduler,
  not in a sleeping goroutine or an extended visibility timeout, so worker slots
  and in-flight-message limits are not consumed while waiting to retry.
- **Backoff without polling churn:** exponential backoff is expressed as a
  one-time schedule fire time, so the queue is not repeatedly re-reading and
  re-hiding the same message across attempts.
- **Deterministic, consumer-owned dead-lettering:** the DLQ decision is driven by
  the `retry_count` carried on the message and the configured `MaxRetryCount`,
  rather than SQS `maxReceiveCount` redrive, giving you explicit control over when
  a message is dead-lettered and what metadata it carries.
- **Self-cleaning schedules:** each retry schedule is created with
  `ActionAfterCompletion = DELETE`, so it removes itself after its single
  invocation and no schedule resources accumulate.

**Accepted tradeoffs.** Because the original is deleted before the retry is
delivered, the model provides **at-least-once** delivery (a delete failure after a
successful schedule/DLQ publish leaves the original for redelivery), and **strict
ordering within a `MessageGroupId` is not preserved for messages that are
retried** — the retried message rejoins the queue later, after messages that were
behind it. Design handlers to be idempotent. These tradeoffs are the deliberate
price paid for group liveness.

### Router configuration

`router.WithRetryModel(m router.RetryModel)` sets the model explicitly and
rejects any value other than `VisibilityRetryModel` or `ScheduledRetryModel`.
`router.WithScheduledRetry(opts ...router.ScheduledRetryOption)` is the usual
entry point: it sets the model to Scheduled **and** attaches a validated
configuration assembled from its sub-options.

| Sub-option | Signature | Description |
| --- | --- | --- |
| `WithSchedulerIdentity` | `WithSchedulerIdentity(targetQueueARN, executionRoleARN string)` | Required. The EventBridge Scheduler target (Entry_Queue) ARN and the execution role ARN the scheduler assumes. A missing item is named individually in the error. |
| `WithScheduledDLQ` | `WithScheduledDLQ(dlqQueueURL string)` | Required. The DLQ destination queue URL for exhausted messages. |
| `WithMaxRetryCount` | `WithMaxRetryCount(n int)` | Inclusive threshold before DLQ routing. Must be within `[0, 2147483647]`. |
| `WithBackoff` | `WithBackoff(base, max time.Duration)` | Base and maximum backoff delay. Each must be within `[1ms, 24h]` and `max >= base`. Base defaults to `1000ms` when unset. |

All Scheduled-model configuration is validated at `router.New` time. An invalid
or incomplete configuration returns an error wrapping
`errors.ErrScheduledRetryConfig` that identifies the offending value, so a
misconfigured route is never built and consumption never starts for it.
Configuring both `WithScheduledRetry` and the observe-only `WithDLQ` on the same
route is a configuration error, regardless of option order.

### Consumer wiring

> The broker does **not** forward the scheduler client or the metrics recorder
> to the consumers it creates. Wire a Scheduled-model route through
> `consumer.New` directly and run it yourself.

`consumer.WithSchedulerClient(consumer.SchedulerClient)` supplies the EventBridge
Scheduler client. A concrete `*scheduler.Client` from
`github.com/aws/aws-sdk-go-v2/service/scheduler` satisfies the interface
directly. A Scheduled-model route given to a consumer without a scheduler client
fails fast at `Run` with `errors.ErrNoSchedulerClient` and never begins
consuming.

`consumer.WithMetrics(consumer.MetricsRecorder)` wires a single recorder whose
methods report each outcome, labeled by route name. The whole recorder is no-op
when nil, and a panicking method is recovered so the message outcome always
completes:

| Method | Emitted when |
| --- | --- |
| `IncSuccess(routeName string)` | A handler succeeds and the original message is deleted. |
| `IncRetry(routeName string)` | A retry schedule is created successfully. |
| `IncDeadLetter(routeName string)` | An exhausted message is published to the DLQ successfully. |
| `IncDLQ(routeName string)` | Under the Visibility model, a message is observed as exhausted (observe-only DLQ). |

A recorder that also implements the optional `consumer.SkipRecorder` interface
receives `IncSkipped(routeName string)` once for every message the consumer
finishes without running its handler because its visibility timeout ran out
before a worker started it (see [Skipped messages](#skipped-messages)). Such a
message never reaches the handler middlewares, so neither `middleware.Metrics`
nor the OpenTelemetry span sees it. `middleware.Metrics` registers the
`loafer_messages_skipped_total` counter for this purpose. `SkipRecorder` is a
separate interface so existing `MetricsRecorder` implementations keep compiling.

### Example

```go
package main

import (
    "context"
    "errors"
    "log/slog"
    "time"

    "github.com/aws/aws-sdk-go-v2/service/scheduler"
    "github.com/aws/aws-sdk-go-v2/service/sqs"

    "github.com/silviolleite/loafer-awsx/conn"
    "github.com/silviolleite/loafer-awsx/consumer"
    "github.com/silviolleite/loafer-awsx/logger"
    "github.com/silviolleite/loafer-awsx/middleware"
    "github.com/silviolleite/loafer-awsx/router"
)

func main() {
    ctx := context.Background()
    log := logger.New()

    cfg, err := conn.New(ctx, conn.WithRegion("us-east-1"))
    if err != nil {
        log.Error("failed to build AWS config", slog.Any("error", err))
        return
    }

    sqsClient := sqs.NewFromConfig(cfg)
    schedulerClient := scheduler.NewFromConfig(cfg)

    handler := func(ctx context.Context, msg middleware.Message) error {
        // Return an error (or call msg.Backoff) to exercise the scheduled-retry path.
        return errors.New("transient failure")
    }

    route, err := router.New("orders.fifo", handler,
        router.WithRunMode(router.PerGroupID),
        router.WithScheduledRetry(
            router.WithSchedulerIdentity(
                "arn:aws:sqs:us-east-1:000000000000:orders.fifo",       // target Entry_Queue ARN
                "arn:aws:iam::000000000000:role/loafer-scheduler-role", // execution role ARN
            ),
            router.WithScheduledDLQ("https://sqs.us-east-1.amazonaws.com/000000000000/orders-dlq.fifo"),
            router.WithMaxRetryCount(5),
            router.WithBackoff(1*time.Second, 15*time.Minute),
        ),
    )
    if err != nil {
        log.Error("failed to build route", slog.Any("error", err))
        return
    }

    // The Scheduled model is wired through consumer.New directly, not broker.New:
    // the scheduler client and metrics recorder are consumer options.
    c, err := consumer.New(sqsClient, route,
        consumer.WithLogger(log),
        consumer.WithSchedulerClient(schedulerClient),
        consumer.WithMetrics(logMetrics{log: log}),
    )
    if err != nil {
        log.Error("failed to build consumer", slog.Any("error", err))
        return
    }

    if err := c.Run(ctx); err != nil {
        log.Error("consumer stopped", slog.Any("error", err))
    }
}

// logMetrics is a consumer.MetricsRecorder, and an optional
// consumer.SkipRecorder, that logs each outcome. A production implementation
// would back these methods with the counters registered by the Metrics
// middleware.
type logMetrics struct{ log *slog.Logger }

func (m logMetrics) IncDLQ(route string)        { m.log.Info("dlq", slog.String("route", route)) }
func (m logMetrics) IncSuccess(route string)    { m.log.Info("success", slog.String("route", route)) }
func (m logMetrics) IncRetry(route string)      { m.log.Info("retry", slog.String("route", route)) }
func (m logMetrics) IncDeadLetter(route string) { m.log.Info("dead-letter", slog.String("route", route)) }
func (m logMetrics) IncSkipped(route string)    { m.log.Info("skipped", slog.String("route", route)) }
```

### Required AWS resources and IAM permissions

The Scheduled model creates one-time schedules and publishes to a DLQ, so the
identities involved need these permissions:

- **The consumer's credentials** need `scheduler:CreateSchedule` to create retry
  schedules and `iam:PassRole` on the execution role passed via
  `WithSchedulerIdentity` (EventBridge Scheduler requires the caller to be
  allowed to pass the role it will assume). They also need `sqs:SendMessage` to
  the DLQ so exhausted messages can be published.
- **The execution role** (the second argument to `WithSchedulerIdentity`) is the
  role EventBridge Scheduler assumes when a schedule fires. It needs
  `sqs:SendMessage` to the Entry_Queue so the re-published retry can be
  delivered, and its trust policy must allow `scheduler.amazonaws.com` to assume
  it.

Each one-time schedule is created with `ActionAfterCompletion = DELETE` and a
disabled flexible time window, so EventBridge Scheduler **self-cleans** the
schedule after its single invocation. The library never tracks or reaps schedule
resources.

### Entry_Queue must use explicit deduplication

A scheduled retry re-publishes the message with an unchanged body but an explicit
`MessageDeduplicationId` distinct from the original. The FIFO Entry_Queue **must
not** rely on content-based deduplication: it must be configured for explicit
deduplication (`MessageDeduplicationId` provided per message). If the queue used
content-based deduplication, the re-published retry would be discarded as a
duplicate of the original because the body is identical.

### Accepted tradeoffs

The Scheduled model deliberately trades two FIFO guarantees for group liveness:

- **At-least-once delivery.** The retry (schedule or DLQ publish) is created
  before the original is deleted. If the delete step fails after a successful
  schedule or publish, both the original and the re-published copy can be in
  play. Handlers must be **idempotent**.
- **In-group ordering is not preserved for retried messages.** Because a failed
  message is deleted and re-published later while the next message in the same
  `MessageGroupId` is processed immediately, strict ordering within a group does
  not hold for messages that are retried.
- **Handler-owned success publishing.** On success the library only deletes the
  message and emits the success metric. Any success-side publishing (to a topic,
  an API, or elsewhere) is the handler's responsibility.

---

## Batched deletes

By default the consumer removes each committed message with its own
`DeleteMessage` call, issued by the worker that processed it. A route can opt in
to removing committed messages through the SQS `DeleteMessageBatch` API instead:

```go
route, err := router.New("orders", handler,
    router.WithDeleteBatch(),
)
```

The option takes no arguments and combines with every run mode and both retry
models. Routes without it keep the synchronous `DeleteMessage` path unchanged.

### How batches form

Batching is **opportunistic** and adds no delay. On a batched-delete route,
every Commit (handler success, or under the Scheduled model a successful retry
schedule or DLQ publish) hands the message's receipt handle to a per-route
queue and the worker moves on to its next message. A set of Sender goroutines
reads that queue. Each Sender blocks until a handle arrives, then takes
whatever other handles are **already** queued, without waiting, up to the AWS
limit of 10, and sends one `DeleteMessageBatch` request immediately.

There is no linger timer and no receive-cycle flush. A batch grows only while
earlier requests are in flight, so the only extra wait a delete can see is the
duration of a request already in progress. Under light load most requests carry
a single entry; as the delete rate rises, batches fill up.

The set of messages that get deleted is identical with and without the option:
handler errors, backoffs, held FIFO messages, and failed schedules or DLQ
publishes are never committed. Success, retry, dead-letter, and observe-only DLQ
signals are emitted under the same conditions on both paths. A failed delete
(request error or a failed entry in the response) is logged once per message
with `"failed to delete message"`, and the message reappears after its
visibility timeout, as with `DeleteMessage`.

Because the delete is asynchronous, the worker does not wait for it and cannot
react to its failure. On a FIFO `PerGroupID` route, if the delete of message A
fails, the next message B of the same group may already be processed, and A is
delivered again after B. The synchronous path only logs a failed delete too, so
the observable behavior is the same, but on a batched-delete route the library
can never hold or fail the group in response to a failed delete.

### When it pays off

A batch request is billed as one request regardless of how many entries it
carries, so the option cuts the number of delete requests by up to 10x. The
savings depend on volume:

- **High-volume queues.** At roughly $0.40 per million standard requests, the
  best case saves about $36 per 100M messages per month. At low volume, batches
  stay small and the savings are negligible. A route runs one Sender per worker,
  and each Sender sends about one request per round trip, so batches start to
  fill only when the delete rate exceeds `workers / RTT`. For example, 8 workers
  with a 5 ms round trip reach about 1,600 deletes per second before batches
  carry more than one entry. Below that rate, the option mainly takes the delete
  round trip off the worker and does not reduce the number of requests.
- **FIFO queues outside high-throughput mode.** These allow 300 API calls per
  second per action. With synchronous deletes, `DeleteMessage` caps you near 300
  messages per second; with batches of 10 the same quota covers up to 3,000.
  Enable the option when a FIFO route's delete rate approaches that quota.

Standard queues have nearly unlimited per-action throughput, so on them the
option is a request-cost optimization only. See the
[batched-delete benchmarks](#batched-delete-benchmarks) for measured request
counts and throughput.

### FIFO latency

On FIFO queues SQS does not deliver the next message of a `MessageGroupId`
until the in-flight one is deleted, so any delay before a delete adds directly
to per-group latency. Opportunistic batching never waits for a fuller batch,
and one group's delete never waits on another group's handler. The delete of a
committed message is sent as soon as a Sender is free; the most it can wait is
one delete request already in flight.

### Client requirement

`consumer.SQSClient` is unchanged. Batched deletes need a client that also
implements `consumer.BatchDeleteClient` (the `DeleteMessageBatch` method).
`*sqs.Client`, as returned by `client.NewSQS`, and `fake.SQSClient` already do.
If a batched-delete route runs with a client that does not, `Consumer.Run` (and
therefore the broker) fails fast with an error matching
`errors.ErrDeleteBatchUnsupported`, before resolving the queue URL or starting
any goroutine. It never falls back silently to single deletes.

### Senders and backpressure

Each batched-delete route runs one Sender per worker (`WithWorkerPoolSize`), so
delete parallelism never drops below the synchronous path, where each worker
issues its own delete. The pending-delete queue holds `WorkerPoolSize ×
MaxMessages` receipt handles (50 with the defaults of 5 workers and 10
messages). When it is full, a committing worker blocks until a Sender takes an
entry, which keeps memory bounded and mirrors a worker blocking on its own
`DeleteMessage`.

### Shutdown and delivery guarantees

On graceful shutdown the consumer keeps accepting deletes until every worker has
exited, then sends every remaining pending delete before `Consumer.Run`
returns. Delete requests use a context that is not canceled by the run context,
and each request is bounded by a 5s timeout, so a stalled request cannot hang
shutdown. No Sender goroutine survives `Run`.

Because the delete is asynchronous to the worker, a message counts as handled
before it is removed from the queue. If the process stops **without** a
graceful shutdown (crash, `SIGKILL`), queued and in-flight deletes are lost and
those messages are redelivered after their visibility timeout. This stays
within the library's at-least-once contract: handlers must be **idempotent**.

---

## Flow control

The consumer only receives a message when it has capacity to start it soon, and
it keeps every received message invisible from the moment it was received until
it reaches an outcome.

### Credit-based admission

Each route has an admission capacity of `WorkerPoolSize + Prefetch` messages.
Every message returned by `ReceiveMessage` holds one credit until it reaches an
outcome (deleted, left for redelivery, backed off, held, or released). Before
each receive, a poller acquires `min(MaxMessages, Prefetch + 1)` credits and asks
for exactly that many messages; credits the response does not use are returned
at once. While every worker is busy, a poller waits for a full batch of
credits, so with the default `Prefetch` receives stay full-sized under backlog
and cost the same number of requests as before. As soon as a worker is waiting
with nothing to run (for example because every pending message belongs to a
FIFO group that is already running), the poller receives with the credits
already free instead, so other groups can reach the idle workers.

| Option | Default | Bounds | Effect |
| --- | --- | --- | --- |
| `router.WithPrefetch(n)` | `MaxMessages` | `0..1000` | Messages held beyond the worker count. Lower values shorten the wait between receive and start but also shrink each receive to `n + 1` messages, which costs more receive requests; `0` receives one message at a time. |
| `router.WithPollers(n)` | `1` | `n >= 1` | Concurrent receive loops sharing the same capacity. Raise it when handlers are fast and the receive round trip is the bottleneck. |

`MaxMessages` (`router.WithMaxMessages`) only sets the size of one receive
request; it no longer sizes any internal buffer.

### Dispatch

- **`Parallel`:** one shared queue; any idle worker takes the next message, so a
  slow handler never blocks receiving or other workers.
- **`PerGroupID`:** a scheduler keeps a FIFO per group key and at most one
  message per group running. Any idle worker takes any group that has pending
  messages and nothing running, so unrelated groups never wait for each other
  and a slow group occupies one worker, not the route. Under the Visibility
  retry model, when a message fails (error or backoff), every pending message of
  the same group is held: its handler does not run and it is not deleted. On a
  FIFO queue held messages are released (visibility 0); SQS still delivers
  nothing from the group while the failed message is in flight, so the group is
  retried in order as soon as the failed message's backoff or visibility timeout
  ends. On other queues held messages keep their current visibility.

### Visibility management

One goroutine per consumer tracks the visibility deadline of every received
message, starting at `receive time + VisibilityTimeout`. An extension becomes
due 10 s before the deadline; when one is due, every extension due within the
next 5 s is sent with it, in `ChangeMessageVisibilityBatch` requests of up to 10
entries (or one `ChangeMessageVisibility` per message when the client does not
implement `consumer.BatchVisibilityClient`). The k-th extension sets the
visibility timeout to `k × VisibilityTimeout`, never past 12 hours after the
receive. While a message waits for a worker it is extended by one
`VisibilityTimeout` at a time, as often as needed, and those extensions are not
counted: `router.WithExtensionLimit(n)` allows exactly `n` extensions after the
handler starts, with `k` counting only those (`0` disables every extension,
including the ones while waiting). Messages that finish before their first due
instant cost no visibility request at all.

`Message.Backoff(delay)` never blocks; the last delay wins and is applied when
the handler returns.

### Sizing

A message waits roughly `t × Prefetch / WorkerPoolSize` before starting, where
`t` is the handler duration, and with `PerGroupID` another `(m − 1) × t` for the
m-th message of a group in one receive. That wait is covered by uncounted
extensions, so it never makes a message expire; it only costs visibility
requests. To avoid any extension, keep `VisibilityTimeout` above that wait plus
the p99 handler duration plus 10 s. For longer handlers, size `ExtensionLimit`
so that `VisibilityTimeout + Σ(k × VisibilityTimeout − 10 s)` for `k = 1..n`
covers the p99 handler duration. Handlers should still be idempotent: SQS
delivery is at least once.

Because waiting messages are always extended, a worker pool whose handlers all
hang keeps up to `Prefetch` received messages invisible until a handler
returns, shutdown releases them, or 12 hours pass since their receive.

### Skipped messages

A message whose visibility deadline has already passed when a worker takes it,
or that has no extension left and less than 1 second of visibility, is not run:
SQS may already have delivered it elsewhere. With extensions enabled this only
happens when they fail (for example, permission or throttling errors, which are
logged at Error); with `ExtensionLimit` 0 it happens whenever the wait outlasts
`VisibilityTimeout`. A skipped message:

- is logged at **Error** (`skipping message whose visibility timeout expired
  before it started`) with `queue_url`, `receipt_handle`, `sqs_message_id`,
  `group_id`, and `receive_count`, so repeated skips of the same message can be
  correlated across deliveries;
- is counted through the optional `consumer.SkipRecorder`
  (`loafer_messages_skipped_total`);
- goes through the observe-only DLQ path like a handler error: when its receive
  count reached the `router.WithDLQ` threshold, the exhausted log,
  `loafer_messages_dlq_total`, and `OnDLQ` fire, because SQS will redrive it
  without its handler having run;
- is left for redelivery. Under the Visibility retry model with `PerGroupID`
  the rest of its group is held, and each held message logs its own Warn
  (`holding message to preserve FIFO group order; ...`), so one skip can show
  up as a short burst of records for that group. Under the Scheduled Retry model
  the group is not held, consistent with that model unblocking groups on
  failure.

Visibility requests run concurrently (up to 8 at a time, and the changes of one
batch at once when the client has no batch API), so one slow request does not
make other messages miss their deadlines.

### Shutdown

When the run context is canceled, the pollers stop, every message whose
handler is running finishes, and every received message that has not started is
released with a visibility timeout of 0, so it and its FIFO group are available
to other consumers at once instead of after a full visibility timeout. On a
batched-delete route the pending deletes are then sent. These final requests are
not canceled by the run context; each is bounded by its own timeout. A handler
that finishes after cancellation still has its outcome (delete, retry schedule,
DLQ publish) applied on a context detached from the cancellation and bounded by
5 seconds.

### Upgrade notes

Flow control changes behavior without changing any exported signature. Review
these points when upgrading from v1.1.x:

- **`ExtensionLimit` window.** `WithExtensionLimit(n)` now allows exactly `n`
  extensions after the handler starts (it allowed `n + 1`). Time spent waiting
  for a worker is covered by extra extensions that are not counted. With
  `VisibilityTimeout` 30 and `ExtensionLimit` 2, a handler started right after
  the receive is covered for about 100 s; before, it was covered for about
  150 s. If your handlers relied on that margin, raise `ExtensionLimit` by one
  or raise `VisibilityTimeout`.
- **Skipped messages.** A message whose visibility ran out before it started is
  logged at Error (it was Warn) with new `sqs_message_id` and `receive_count`
  fields, reported through the optional `consumer.SkipRecorder`, and observed by
  the DLQ path. The DLQ exhausted log also gained `sqs_message_id`. See
  [Skipped messages](#skipped-messages).
- **`Backoff` timing.** `Message.Backoff(delay)` never blocks and the last delay
  wins. The visibility change is applied when the handler returns, not at the
  moment `Backoff` is called.
- **Shutdown.** Messages received but not started are released (visibility 0)
  instead of being run with a canceled context.
- **`PerGroupID` dispatch.** Groups are no longer pinned to a worker by hash;
  any idle worker takes any ready group, one message per group at a time.
- **`MaxMessages`.** It only sets the size of one receive request; use
  `WithPrefetch` to bound how many received messages wait for a worker.
- **`fake.SQSClient`.** The fake now implements `ChangeMessageVisibilityBatch`,
  which the consumer prefers. Unless `ChangeMessageVisibilityBatchFunc` is set,
  the fake replays each batch entry through `ChangeMessageVisibility`, so
  existing tests keep observing every change through `ChangeMessageVisibilityFunc`
  and `ChangeMessageVisibilityCalls`. Set `ChangeMessageVisibilityBatchFunc` to
  observe the batch requests themselves.

---

## Benchmarks

The numbers below compare the per-message processing overhead of `loafer-awsx`
with [JustCodes/loafer-go](https://github.com/JustCodes/loafer-go) for both
standard and FIFO (PerGroupID) routing.

Both libraries are driven by the same in-memory SQS client, a no-op handler, and
an identical 8-worker pool, so the results isolate library overhead (dispatch,
worker routing, visibility bookkeeping) and deliberately exclude AWS and network
latency. In production, end-to-end throughput is dominated by SQS round-trips, so
treat these figures as a measure of framework cost, not real-world throughput.

| Mode | Library | Time/op | Throughput | Allocs/op | Bytes/op |
| --- | --- | ---: | ---: | ---: | ---: |
| Standard | `loafer-awsx` | ~5.6 µs | ~178k msg/s | 19 | 1,207 B |
| Standard | `loafer-go` | ~8.5 µs | ~117k msg/s | 19 | 1,245 B |
| FIFO | `loafer-awsx` | ~6.5 µs | ~154k msg/s | 22 | 1,557 B |
| FIFO | `loafer-go` | ~8.7 µs | ~114k msg/s | 22 | 1,589 B |

Medians of 24 samples (four runs of `-benchtime=2s -count=6`) on an Intel Core
i5-8265U (Go 1.26, `linux/amd64`). Absolute numbers are machine-specific; the
relative gap is what matters, and both the code and methodology are
reproducible.

Relative to `loafer-go`:

- **Standard queue:** ~34% lower latency, ~52% higher throughput, ~3% less
  memory per message, and the same number of allocations.
- **FIFO queue:** ~26% lower latency, ~35% higher throughput, ~2% less memory
  per message, and the same number of allocations.

The gap moved between runs (32–48% lower latency for standard, 25–36% for
FIFO), but `loafer-awsx` was faster in every run.

The benchmarks live in their own module under [`benchmarks/`](benchmarks) (kept
separate so the competitor dependency never touches the library's `go.mod`). To
reproduce:

```bash
cd benchmarks
go test -run '^$' -bench . -benchtime=2s -count=6
```

### Batched-delete benchmarks

These benchmarks compare the synchronous `DeleteMessage` path with
[`WithDeleteBatch()`](#batched-deletes) for standard and FIFO (`PerGroupID`, 64
message groups) routes. They use the same in-memory SQS client, no-op handler,
and 8-worker pool as above. With `latency=2ms`, every delete request
(`DeleteMessage` or `DeleteMessageBatch`) is delayed by 2 ms to stand in for a
network round trip. `delete-calls/msg` is the number of delete requests per
message; `entries/batch` is the average number of entries per
`DeleteMessageBatch` request.

| Benchmark | Delete latency | Time/op | Throughput | delete-calls/msg | entries/batch |
| --- | --- | ---: | ---: | ---: | ---: |
| StandardSync | 0 | 1.36 µs | 736,202 msg/s | 1.000 | – |
| StandardBatch | 0 | 1.70 µs | 586,698 msg/s | 0.974 | 1.03 |
| FIFOSync | 0 | 1.42 µs | 704,286 msg/s | 1.000 | – |
| FIFOBatch | 0 | 1.76 µs | 567,352 msg/s | 0.995 | 1.01 |
| StandardSync | 2 ms | 284.0 µs | 3,522 msg/s | 1.000 | – |
| StandardBatch | 2 ms | 28.3 µs | 35,372 msg/s | 0.100 | 9.99 |
| FIFOSync | 2 ms | 283.9 µs | 3,523 msg/s | 1.000 | – |
| FIFOBatch | 2 ms | 28.2 µs | 35,410 msg/s | 0.100 | 9.99 |

Medians of 6 samples (`-benchtime=2s -count=6`) on an Apple M5 (10 cores),
Go 1.27, `darwin/arm64`. Every receive was full (0.100 `receive_reqs/msg`).

- **With 2 ms delete latency:** batches were almost always full (9.99 entries),
  so delete requests dropped by 90% and throughput rose about 10x on both
  standard and FIFO routes. The synchronous path is bound by 8 workers each
  blocking on one delete, a ceiling of 4,000 msg/s; it reaches 88% of it.
  Batching also used about 170 B and 4 allocations less per message.
  Run-to-run spread was 0.5% or less.
- **With zero delete latency:** batches barely formed (1.01–1.03 entries), so
  batching only added work: about 25% more time, 390–400 B and 7 allocations
  more per message than the synchronous path. Run-to-run spread reached 38%,
  so read these rows as orders of magnitude. Do not expect a speedup from
  batching when deletes are this cheap.

In short, `WithDeleteBatch()` pays off when delete round trips are real, as
with any networked SQS endpoint, and volume is high. With in-memory,
zero-latency deletes it is slower per message and uses more memory and
allocations.

Compared with v1.1.1, run back to back on the same machine:

| Benchmark | Delete latency | v1.1.1 | flow control | Time/op |
| --- | --- | ---: | ---: | ---: |
| StandardSync | 2 ms | 323.8 µs (3,089 msg/s) | 284.0 µs (3,522 msg/s) | −12% |
| FIFOSync | 2 ms | 319.3 µs (3,132 msg/s) | 283.9 µs (3,523 msg/s) | −11% |
| StandardBatch | 2 ms | 28.2 µs | 28.3 µs | ~0% |
| FIFOBatch | 2 ms | 28.2 µs | 28.2 µs | ~0% |
| StandardSync | 0 | 1.04 µs | 1.36 µs | +31% |
| StandardBatch | 0 | 1.44 µs | 1.70 µs | +18% |
| FIFOSync | 0 | 1.13 µs | 1.42 µs | +26% |
| FIFOBatch | 0 | 1.64 µs | 1.76 µs | +8% |

With 2 ms deletes the synchronous path rose from 77% to 88% of its 4,000 msg/s
ceiling, and batched routes were already at their limit. With zero-latency
deletes the flow-control pipeline adds about 0.1–0.3 µs of fixed cost per
message, three orders of magnitude below a real SQS round trip, and batches
no longer form (v1.1.1 reached 1.20–1.36 entries). Every scenario allocates
205–320 B and 1–4 allocations less per message than v1.1.1. To reproduce:

```bash
cd benchmarks
go test -run '^$' -bench 'Delete' -benchtime=2s -count=6
```

### Flow-control benchmarks

`BenchmarkFlowControl` runs the route the flow-control design targets: 30
workers, `MaxMessages` 10, a 2 ms handler, a 5 ms simulated receive round trip,
and 64 message groups for `PerGroupID`. `queue_wait_ms` is the mean time
between the receive and the handler start.

| Scenario | Throughput | queue_wait_ms | receive_reqs/msg | visibility_reqs/msg |
| --- | ---: | ---: | ---: | ---: |
| parallel, pollers=1 | 1,843 msg/s | 0.06 | 0.101 | 0 |
| parallel, pollers=2 | 3,688 msg/s | 0.05 | 0.102 | 0 |
| pergroup, pollers=1 | 1,831 msg/s | 0.07 | 0.101 | 0 |
| pergroup, pollers=2 | 3,669 msg/s | 0.07 | 0.102 | 0 |

With a 2 ms handler the single poller is the bottleneck (about 10 messages per
5 ms round trip); a second poller doubles throughput without holding more
messages. Receives stay full (0.1 requests per message) and no visibility
request is needed.

Compared with v1.1.1, which buffered up to `MaxMessages` messages per worker,
on the same scenario with slower handlers and one poller:

| Scenario | Version | Throughput | Mean wait | Max wait | receive_reqs/msg |
| --- | --- | ---: | ---: | ---: | ---: |
| parallel, 20 ms handler | v1.1.1 | 1,088 msg/s | 54.0 ms | 242 ms | 0.165 |
| parallel, 20 ms handler | flow control | 1,460 msg/s | 1.2 ms | 4.7 ms | 0.106 |
| pergroup, 20 ms handler | v1.1.1 | 512 msg/s | 50.6 ms | 247 ms | 0.165 |
| pergroup, 20 ms handler | flow control | 1,458 msg/s | 1.2 ms | 4.0 ms | 0.106 |
| parallel, 100 ms handler | v1.1.1 | 239 msg/s | 345 ms | 1,208 ms | 0.421 |
| parallel, 100 ms handler | flow control | 297 msg/s | 28.1 ms | 86 ms | 0.129 |
| pergroup, 100 ms handler | v1.1.1 | 106 msg/s | 261 ms | 1,208 ms | 0.420 |
| pergroup, 100 ms handler | flow control | 297 msg/s | 28.1 ms | 86 ms | 0.129 |

Single runs of 3,000 messages on an Apple M5 (10 cores), Go 1.27, `darwin/arm64`.
The maximum wait of v1.1.1 (about 12 × the handler duration) is the time a
message spent in a worker buffer while its visibility timeout was already
running; with flow control it stays below one handler duration. `PerGroupID`
throughput nearly triples because groups are no longer pinned to a worker by
hash. To reproduce the flow-control table:

```bash
cd benchmarks
go test -run '^$' -bench 'FlowControl' -benchtime=3000x
```

---

## Acknowledgements

This project was inspired by [JustCodes/loafer-go](https://github.com/JustCodes/loafer-go).

---

## License

See [LICENSE](./LICENSE).
