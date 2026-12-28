<div align="center">

# Ley

**Publish a message once. The broker appends it in order. Consumers pull at their own pace and keep their own progress.**

![Node.js](https://img.shields.io/badge/Node.js-24-339933?logo=node.js&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-7-3178C6?logo=typescript&logoColor=white)
![Express](https://img.shields.io/badge/Express-5-000000?logo=express&logoColor=white)
![Zod](https://img.shields.io/badge/Zod-4-3E67B1)
![Vitest](https://img.shields.io/badge/Vitest-5-6E9F18?logo=vitest&logoColor=white)
![Supertest](https://img.shields.io/badge/Supertest-7-2E7D32)
![tsx](https://img.shields.io/badge/tsx-4-3178C6)
![pnpm](https://img.shields.io/badge/pnpm-12-F69220?logo=pnpm&logoColor=white)

</div>

## What is Ley?

Ley is a minimal event streaming engine: a single-process, in-memory, append-only log exposed through a small REST API. Producers publish JSON messages over HTTP. Consumers pull batches by offset, process messages one at a time, and manage their own progress.

A reusable consumer runtime adds a shared mutex, deadline-ordered retries, exponential backoff with jitter, an in-memory dead-letter list, and graceful shutdown. The broker also keeps an in-memory registry of consumer destinations. Each consumer registers its destination on start and removes it on graceful shutdown.

This repository contains the V0.1 broker foundation, the V0.2 consumer failure-handling runtime, and the V1.1 Part A consumer refactor in the example tree. V1.1 documentation is not written yet.

---

## Problem

An ordered log alone is not enough for real consumers. A consumer must keep polling, serialize work, handle failures without blocking later messages, bound retries, and shut down cleanly.

Ley separates these concerns. The broker stores the ordered log and does not track consumer progress. Each consumer owns its offset, retry queue, and dead letters. The broker's synchronous append path assigns every accepted message a unique, gap-free offset without a database or external infrastructure.

---

## Features

- REST API to publish and fetch JSON messages by offset
- Append-only in-memory log with unique, gap-free offsets
- Synchronous append path: concurrent publishes cannot interleave, and readers see stable prefixes
- Explicit total order: append order, not producer creation time
- Zod schema validation and consistent `400`, `404`, and `500` error responses
- In-memory consumer registry with register and unregister endpoints
- Reusable `Consumer` runtime with a local offset and polling loop
- One shared async mutex for normal messages and retries
- Deadline-ordered retry queue backed by a binary min-heap
- Wake-up signal for deadline waits without busy polling
- Exponential backoff with 30% jitter and a 20-second cap
- Five retries after the first attempt, then an in-memory dead-letter list
- Consumer graceful shutdown: finish active work, cancel queued work, unregister the destination, and force exit after 10 seconds if shutdown hangs
- Three example consumers: notification, analytics, and reporting
- Three example producers: order, inventory, and payment
- Concurrent publisher script that sends 100 overlapping requests and checks offset uniqueness and continuity
- Unit and integration tests for the API, concurrency, ordering, consumer retries, shutdown, and bulk fan-out

---

## How it works

```mermaid
flowchart LR
    subgraph Broker["Broker"]
        API["Express API"]
        Log[("In-memory append-only log")]
        Registry[("Consumer registry")]
        API --> Log
        API --> Registry
    end

    subgraph Runtime["Consumer runtime"]
        Poll["Polling loop"]
        Offset["Local offset"]
        Mutex["Shared async mutex"]
        Processor["Message processor"]
        Retry["Retry queue / min-heap"]
        Scheduler["Retry scheduler"]
        Dead["In-memory dead-letter list"]

        Poll --> Offset
        Poll --> Mutex
        Mutex --> Processor
        Processor -->|"failure"| Retry
        Retry --> Scheduler
        Scheduler --> Mutex
        Scheduler -->|"retries exhausted"| Dead
    end

    API -->|"fetch batch by offset"| Poll
    Poll -->|"register / unregister"| Registry
    Processor -->|"success advances offset"| Offset
```

1. A producer sends a JSON message to `POST /api/v1/messages`. Express parses the body, Zod validates it, and `append` reads the current length, pushes a clone, and returns the assigned offset in one synchronous block.
2. A consumer starts by registering its destination with the broker, then fetches batches from its local offset. The defaults are a batch size of 10 and a poll interval of 1 second.
3. The consumer processes each batch sequentially. Normal messages and due retries pass through the same shared mutex, so the consumer runs one task at a time.
4. On success, the consumer advances its offset. On failure, it creates a retry entry with a deadline from the backoff policy. Once the retry is queued, the consumer advances its offset and continues with later messages.
5. The retry scheduler waits for the earliest deadline, dequeues the due entry, and runs it through the same mutex. A failed retry updates its retry count and last error, then is rescheduled until the limit is reached. Exhausted entries move to the in-memory dead-letter list.
6. On `SIGINT` or `SIGTERM`, the consumer stops fetching, aborts in-flight waits, finishes active work, cancels work still waiting for the mutex, stops the scheduler concurrently, and unregisters its destination.

For the full V0.2 flow, retry lifecycle, and component map, read [docs/v0.2/architecture.md](docs/v0.2/architecture.md).

### Ordering and failure handling

- **Atomic offset assignment.** `append` assigns the offset and inserts the message in one synchronous block. Node runs that block to completion before another request handler runs, so concurrent publishes cannot share or skip an offset.
- **Append order is the total order.** `timestamp.created_at` is metadata only. Offset `n` was appended before offset `n + 1`.
- **Rejected messages consume no offset.** Validation fails before `append`, so invalid publishes do not create gaps.
- **Stable reads.** The log is append-only. A reader that fetches during publishing sees a prefix of the final log, never a partial or reordered message.
- **Per-key order is a projection of append order.** The broker gives no stronger per-key guarantee. Producers that need causal per-key order must serialize their own publishes.
- **Copies on write and read.** `structuredClone` prevents callers from changing stored messages through external references.
- **Retries are consumer-owned.** The broker does not track attempts, failures, or dead letters. A failed message is scheduled in a min-heap ordered by `nextRetryAt`, so a retry due in 3 seconds does not wait behind one due in 20 seconds.
- **Backoff is bounded.** The delay grows as 2 s, 4 s, 8 s, 16 s, and 20 s at the cap, with 30% jitter around the capped value. The final delay never exceeds `maxRetryDelayMs`.
- **Shutdown does not count cancelled work as a failure.** The scheduler stops at the same time as the consumer drains, so a retry cancelled while waiting for the mutex is not rescheduled.
- **State is volatile.** Messages, offsets, retries, and dead letters live in memory. A restart loses them. Messages can replay from offset `0`, so duplicate processing is possible.

Detailed failure behavior and limits are in [docs/v0.2/architecture.md](docs/v0.2/architecture.md) and [docs/v0.2/decisions.md](docs/v0.2/decisions.md).

---

## API

Base URL: `http://localhost:3000`

### `GET /health`

Returns broker health.

```json
{ "status": "ok" }
```

### `POST /api/v1/messages`

Publishes a message.

```json
{
  "key": "order-1234",
  "value": {
    "event_type": "order.created",
    "payload": {
      "order_id": "1234",
      "user_id": "user_123",
      "amount": 1000,
      "currency": "INR"
    }
  },
  "timestamp": {
    "created_at": "2026-01-01T00:00:00.000Z"
  },
  "headers": {
    "source": "order-service",
    "content_type": "application/json"
  }
}
```

Message requirements:

- `key`: string
- `value.event_type`: string
- `value.payload`: non-empty object
- `timestamp.created_at`: ISO 8601 datetime string
- `headers.source` and `headers.content_type`: strings

Success response (`201`):

```json
{
  "offset": 0,
  "message": "Message published successfully"
}
```

Errors:

- `400` for malformed JSON or an invalid message structure.

### `GET /api/v1/messages?offset=0&limit=10`

Fetches messages starting at `offset`.

- `offset`: optional, defaults to `0`, must be a non-negative integer.
- `limit`: optional, defaults to `10`, must be a positive integer.

Success response (`200`):

```json
{
  "messages": [
    {
      "key": "order-1234",
      "value": {
        "event_type": "order.created",
        "payload": {
          "order_id": "1234",
          "user_id": "user_123",
          "amount": 1000,
          "currency": "INR"
        }
      },
      "timestamp": {
        "created_at": "2026-01-01T00:00:00.000Z"
      },
      "headers": {
        "source": "order-service",
        "content_type": "application/json"
      }
    }
  ],
  "offset": 0,
  "limit": 10
}
```

An empty log, or an offset at or beyond the end of the log, returns an empty `messages` array.

Errors:

- `400` for an invalid offset or limit.

### `POST /api/v1/consumers`

Registers a consumer destination. The registry is in memory and does not route messages or track offsets.

Request body:

```json
{
  "destination": "notification"
}
```

Success response (`201`):

```json
{
  "message": "Consumer registered successfully",
  "destination": "notification",
  "status": "active",
  "registeredAt": "2026-01-01T00:00:00.000Z"
}
```

Errors:

- `400` for a missing or blank destination.
- `409` when the destination is already registered.

### `DELETE /api/v1/consumers/:destination`

Removes a destination from the registry. Returns `204` with no body. Removing an unknown destination also returns `204`.

### Error response shape

```json
{
  "status": "fail",
  "message": "Invalid message structure"
}
```

Unknown endpoints return `404` with `{ "status": "fail", "message": "Route GET /api/v1/unknown not found" }`. Unexpected errors return `500` with `{ "status": "error", "message": "Something went wrong" }`.

### Example requests

Publish:

```bash
curl -X POST http://localhost:3000/api/v1/messages \
  -H "Content-Type: application/json" \
  -d '{
    "key": "order-1234",
    "value": {
      "event_type": "order.created",
      "payload": { "order_id": "1234", "user_id": "user_123" }
    },
    "timestamp": { "created_at": "2026-01-01T00:00:00.000Z" },
    "headers": {
      "source": "order-service",
      "content_type": "application/json"
    }
  }'
```

Fetch:

```bash
curl "http://localhost:3000/api/v1/messages?offset=0&limit=10"
```

Register and unregister a consumer:

```bash
curl -X POST http://localhost:3000/api/v1/consumers \
  -H "Content-Type: application/json" \
  -d '{"destination":"notification"}'

curl -X DELETE http://localhost:3000/api/v1/consumers/notification
```

---

## Tech stack

| Layer | Technology | Why it is used |
| --- | --- | --- |
| Runtime | Node.js 24 (tested) | Server and example consumer runtime |
| Language | TypeScript 7 | Strict type checking and ESM output |
| API | Express 5 | REST endpoints and middleware |
| Storage | In-memory array | Append-only log with array indexes as offsets |
| Validation | Zod 4 | Message validation and ISO datetime checks |
| Dev runner | tsx 4 | Runs TypeScript directly in watch mode |
| Testing | Vitest 5 + Supertest 7 | Unit, integration, and HTTP tests |
| Package manager | pnpm 12 | Dependency install and scripts |
| External services | None | No database, Redis, Docker, or broker dependency |

---

## Architecture

```text
ley/
├── src/
│   ├── broker/
│   │   ├── start/                 # Express app, server, and root router
│   │   └── modules/
│   │       ├── broker/            # Publish and fetch service
│   │       ├── consumer/          # Destination registry and HTTP endpoints
│   │       ├── message/           # Message model, schema, routes, controller
│   │       └── storage/           # In-memory append-only log
│   ├── middlewares/               # 404 and error handling
│   └── shared/                    # AppError
├── examples/
│   ├── producer/                  # Order, inventory, and payment producers
│   ├── consumer/
│   │   ├── application/           # Notification, analytics, and reporting apps
│   │   ├── core/                  # Consumer runtime, offset, mutex, retry
│   │   └── shared/                # Min-heap, wake-up signal, shutdown
│   └── concurrent-publisher.ts    # 100-message concurrent publish check
├── tests/
│   ├── unit/                      # Broker and consumer component tests
│   └── integration/               # API, concurrency, consumer, bulk tests
├── docs/
│   ├── v0.1/                      # Broker foundation
│   └── v0.2/                      # Consumer failure handling and ordering
├── package.json
├── tsconfig.json
└── README.md
```

Detailed design notes are in [docs/v0.1/architecture.md](docs/v0.1/architecture.md) and [docs/v0.2/architecture.md](docs/v0.2/architecture.md).

---

## Getting started

### Prerequisites

- Node.js (tested on Node.js 24)
- pnpm 12 (pinned in `package.json`)
- No database, Redis, or Docker setup is needed

### Install

```bash
pnpm install
```

### Run locally

Start the broker in one terminal:

```bash
pnpm dev:broker
```

The broker listens on `http://localhost:3000` by default. Set `PORT` to use a different port.

Start one or more consumers in separate terminals:

```bash
pnpm dev:notification
pnpm dev:analytics
pnpm dev:reporting
```

Each consumer is a long-running process. It registers its destination on start, polls the broker in batches of 10 every second, and starts at offset `0`. Each consumer reads the whole log independently. The example processors add a delay and a simulated failure rate:

| Consumer | Processing delay | Failure rate |
| --- | --- | --- |
| `notification` | 5 seconds | 40% |
| `analytics` | 3 seconds | 20% |
| `reporting` | 7 seconds | 50% |

Publish example messages in separate terminals:

```bash
pnpm dev:order
pnpm dev:inventory
pnpm dev:payment
```

Each producer script publishes one message. Under `tsx watch`, the watcher stays active so it can rerun after file changes. The example clients hard-code `http://localhost:3000`, so they do not follow a custom `PORT`.

Run the concurrent publisher after starting the broker:

```bash
pnpm exec tsx examples/concurrent-publisher.ts
```

It sends 100 messages concurrently and reports whether every accepted message received a unique, continuous offset.

### Tests

```bash
# Full Vitest suite
pnpm test

# Focused suites
pnpm test:unit
pnpm test:integration

# Watch mode
pnpm test:watch

# Type checking
pnpm typecheck
```

Integration tests use Supertest against the Express app and an ephemeral local server for concurrency tests. They do not require a separately started broker.

---

## Configuration

| Variable | Purpose |
| --- | --- |
| `PORT` | Broker HTTP port (default `3000`) |

Ley reads no other environment variables and does not load a `.env` file. Set `PORT` in the shell when starting the broker. The example clients still target port `3000`.

---

## Health check

`GET /health` on the broker returns `200` with `{ "status": "ok" }` while the process is up. It has no external dependencies to check.

There is no metrics endpoint, Prometheus integration, or structured logging pipeline. Examples and error paths write to the console.

---

## Known limitations

- Single node and in-memory only. Restarting the broker loses all messages.
- No disk persistence, replication, or durability guarantees.
- No consumer groups, subscriptions, or broker-managed offsets. Every consumer reads the full log from its own local offset.
- The consumer registry only stores destinations. It does not route messages, track delivery, or check consumer liveness. `DELETE` returns `204` even for an unknown destination.
- Pull-based consumption only; there is no push delivery.
- No message deletion, retention, compaction, or TTL.
- No authentication, authorization, TLS, or rate limiting.
- No exactly-once processing. Duplicate processing is possible after a restart or a crash between a side effect and progress recording.
- Consumer offsets, pending retries, and dead letters are in memory. Restarting a consumer resets its offset to `0` and loses pending retries and dead letters.
- The append-order guarantee depends on the publish path staying synchronous in one process. It does not extend across processes.
- Append order is not timestamp order or per-key causal order. Per-key order is only the projection of append order.
- Example clients hard-code `http://localhost:3000`, so they break if the broker uses a different `PORT`.
- The example processors' delays and failure rates are demo behavior, not production policy.
- Consumer shutdown waits for active work and forces exit after 10 seconds if shutdown hangs.

---

## Documentation

| Document | What it covers |
| --- | --- |
| [Documentation index](docs/README.md) | Versioned documentation and reading order |
| [V0.1 — Architecture](docs/v0.1/architecture.md) | Broker contract, components, message lifecycle, and in-memory log |
| [V0.1 — Decisions](docs/v0.1/decisions.md) | Why in-memory storage, offset reads, pull consumption, and separate clients |
| [V0.2 — Architecture](docs/v0.2/architecture.md) | Consumer runtime, shared mutex, retries, dead letters, shutdown, and ordering |
| [V0.2 — Decisions](docs/v0.2/decisions.md) | Trade-offs behind the consumer and retry design |
| [V0.2 — What we built](docs/v0.2/what-we-did.md) | Feature history, owning files, and verification |

The V0.1 and V0.2 documents are historical snapshots. The V1.1 Part A consumer refactor and consumer registry are in the source tree but are not yet described in `docs/`.

---

## Roadmap

V1.1 consumer work is in progress. Part A in this tree moves the consumer runtime into `examples/consumer/core`, adds the notification, analytics, and reporting application consumers, and adds broker-side consumer registration. Its design notes are not written yet.

Durable storage, durable offsets, persistent retry and dead-letter queues, consumer groups, partition assignment, leases, heartbeats, fencing tokens, and exactly-once processing remain deferred. See the [V0.2 architecture](docs/v0.2/architecture.md) for the deferred list.

---

## Contributing

1. Create a feature branch from `main`.
2. Keep changes small and focused.
3. Run `pnpm typecheck` and `pnpm test` before opening a pull request.
4. Update docs when behavior or architecture changes.

---

## License

ISC
