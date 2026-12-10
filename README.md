# nest-kafka

A NestJS microservices playground, managed as an [Nx](https://nx.dev) monorepo. It demonstrates:

- An HTTP API gateway that publishes events to Kafka.
- A notification microservice that consumes those events and routes failures to a Dead Letter Queue (DLQ).
- A product service that demonstrates **cache-aside** and **write-through** caching patterns backed by Redis.

## Architecture

```
┌──────────────┐        GET /api/create-user        ┌──────────────────┐
│   Client     │ ─────────────────────────────────▶ │   api-gateway     │
└──────────────┘                                    │  (HTTP, :3000)    │
                                                    └────────┬─────────┘
                                                             │ emit("user-created")
                                                             ▼
                                                    ┌──────────────────┐
                                                    │   Kafka broker    │
                                                    │    (:9092)        │
                                                    └────────┬─────────┘
                                                             │ @EventPattern("user-created")
                                                             ▼
                                                    ┌──────────────────┐
                                                    │ notification-     │
                                                    │ service           │  (processing fails)
                                                    └────────┬─────────┘
                                                             │ emit("user_created_dlq")
                                                             ▼
                                                    ┌──────────────────┐
                                                    │  Kafka broker    │
                                                    │  (DLQ topic)     │
                                                    └────────┬─────────┘
                                                             │ @EventPattern("user_created_dlq")
                                                             ▼
                                                    ┌──────────────────┐
                                                    │ notification-     │
                                                    │ service (DLQ)     │
                                                    └──────────────────┘
```

Product service caching flow:

```
┌──────────────┐   GET /api/product/:id   ┌──────────────────┐
│   Client     │ ───────────────────────▶ │  product-service  │
└──────────────┘                          │   (HTTP, :3000)   │
                                          └────────┬─────────┘
                                cache hit?         │
                         ┌─────────────────────────┴─────────────────────────┐
                         ▼                                                    ▼
                 ┌──────────────┐   miss → read from store        ┌──────────────────┐
                 │    Redis     │ ◀────────────────────────────── │   fake.db.ts     │
                 │  (:6379)     │ ── write back after miss ──────▶ │ (in-memory data) │
                 └──────────────┘                                  └──────────────────┘
```

### Projects

| Project | Type | Description |
| --- | --- | --- |
| `api-gateway` | NestJS HTTP app | Exposes `GET /api/create-user`, publishes a `user-created` event to Kafka. Runs on port `3000` (override with `PORT`). |
| `notification-service` | NestJS microservice | Kafka consumer subscribed to `user-created`. On failure it publishes to the `user_created_dlq` topic and also consumes/handles DLQ events. Uses consumer group `notification-group`. |
| `product-service` | NestJS HTTP app | Demonstrates **cache-aside** (read) and **write-through** (update) caching against Redis on port `3000` (override with `PORT`). |
| `api-gateway-e2e` | E2E tests | End-to-end tests for the gateway. |
| `notification-service-e2e` | E2E tests | End-to-end tests for the notification service. |
| `product-service-e2e` | E2E tests | End-to-end tests for the product service. |

## Current implementation

- **api-gateway** (`api-gateway/src`)
  - `app.module.ts` registers a `ClientKafka` named `KAFKA_SERVICE` with `clientId: api-gateway`, brokers `localhost:9092`, and consumer group `api-gateway-group`.
  - `app.controller.ts` exposes `GET /api/create-user`, which emits the `user-created` event and responds with a success payload.
- **notification-service** (`notification-service/src`)
  - `main.ts` boots a Nest microservice over `Transport.KAFKA` (`clientId: notification-consumer`, consumer group `notification-group`, `fromBeginning: true`).
  - `app.module.ts` registers a `ClientKafka` named `KAFKA_SERVICE` (`clientId: notification-client`, producer using `LegacyPartitioner`) so the service can publish DLQ events itself.
  - `app.controller.ts` handles `user-created` with `@EventPattern`. Any error thrown while processing is caught and the original payload plus error details are emitted to the `user_created_dlq` topic.
- **product-service** (`product-service/src`)
  - `app.module.ts` registers `CacheModule` globally with a Redis store (`localhost:6379`) and a default TTL of `60` seconds.
  - `main.ts` boots an HTTP app with global prefix `api` on port `3000` (override with `PORT`).
  - `app.controller.ts` exposes `GET /api/product/:id` (read) and `GET /api/product/:id/:price` (update).
  - `app.service.ts` implements both caching patterns described below, using an in-memory `fake.db.ts` as the source of truth.

## Caching patterns

### Cache-aside (read)

Implemented in `getProduct(id)` (`product-service/src/app/app.service.ts`):

1. Look up `product:${id}` in Redis.
2. On a **hit**, return the cached value.
3. On a **miss**, read the product from the "database" (`fake.db.ts`), write it to Redis, then return it.

```sh
curl http://localhost:3000/api/product/1
# first call  -> "Cache Miss" then data returned and cached
# second call -> "Cache Hit"  then data returned from Redis
```

### Write-through (update)

Implemented in `updateProduct(id, price)` (`product-service/src/app/app.service.ts`):

1. Update the product in the "database" (`fake.db.ts`).
2. Write the updated product to Redis in the same operation, so the cache never serves stale data.

```sh
curl http://localhost:3000/api/product/1/6000
# updates price in the fake DB and immediately refreshes the "product:1" cache entry
```

> Cache keys use the `product:<id>` format and entries expire after the 60s TTL. The store is a simple in-memory `fake.db.ts`; swap it for a real database to make the pattern production-ready.

## Dead Letter Queue (DLQ)

The notification service demonstrates a simple Dead Letter Queue pattern for events that fail processing:

1. `handleUserCreated` receives a `user-created` event inside a `try/catch`.
2. On failure, the error is logged and a new event is emitted to the **`user_created_dlq`** topic with this shape:

   ```json
   {
     "failedData": { "id": 1, "name": "Santosh KUmar Sah", "email": "Ssah5803@gmail.com" },
     "error": "Payment service failed",
     "failedAt": "2026-12-10T00:00:00.000Z"
   }
   ```

3. `handleDLQ` subscribes to `user_created_dlq` via `@EventPattern` and logs the received DLQ event, so failed messages are preserved for inspection or later replay instead of being lost.

> The current implementation throws `new Error('Payment service failed')` inside `handleUserCreated` on purpose, so every `user-created` event is routed to the DLQ to demonstrate the flow. Remove or guard that throw to process events normally.

## Tech stack

- [Nx](https://nx.dev) 24 monorepo tooling
- [NestJS](https://nestjs.com) 12 (HTTP + microservices)
- [KafkaJS](https://kafka.js.org) via `@nestjs/microservices`
- Apache Kafka 3.9 (Docker)
- [Redis](https://redis.io) 7 with `@nestjs/cache-manager` + `cache-manager-redis-store`
- Jest for unit/e2e tests

## Prerequisites

- Node.js (see `package.json` / `@types/node`; Node 20+ recommended)
- npm (workspace uses `npm@11`)
- Docker (for Redis and the Kafka broker)

## Getting started

### 1. Install dependencies

```sh
npm install
```

### 2. Start infrastructure (Redis + Kafka)

```sh
docker compose up -d
```

This launches:

- **Redis** on `localhost:6379` (used by `product-service`).
- **Kafka** on `localhost:9092` (single-node, KRaft mode) — used by the event flow.

> The Kafka service in `docker-compose.yml` is currently commented out. Uncomment it (and restart `docker compose up -d`) if you want to run the `api-gateway` → `notification-service` flow. Redis is enabled by default for the caching demo.

### 3. Run the services

Run each service in its own terminal:

```sh
# Terminal 1 — HTTP API gateway (http://localhost:3000)
npx nx serve api-gateway

# Terminal 2 — Kafka notification consumer
npx nx serve notification-service

# Terminal 3 — Product service with Redis caching
#             (also defaults to :3000, so set PORT to avoid a clash)
PORT=3001 npx nx serve product-service
```

Run several at once:

```sh
npx nx run-many -t serve -p api-gateway notification-service
```

> `api-gateway` and `product-service` both default to port `3000`. Run them one at a time or start `product-service` with a different `PORT` (e.g. `PORT=3001`).

### 4. Trigger an event

```sh
curl http://localhost:3000/api/create-user
```

The gateway publishes `user-created` to Kafka, and `notification-service` logs the event, the processing error, and the DLQ event:

```
Event Received { id: 1, name: 'Santosh KUmar Sah', email: 'Ssah5803@gmail.com' }
Payment service failed
DLQ EVENT RECEIVED
{ data: { failedData: {...}, error: 'Payment service failed', failedAt: ... } }
```

### 5. Try the cache patterns

```sh
# Cache-aside: first call is a miss, subsequent calls are hits
curl http://localhost:3000/api/product/1
curl http://localhost:3000/api/product/1

# Write-through: updates the store and refreshes the cache entry
curl http://localhost:3000/api/product/1/6000
```

(Use `PORT=3001` in the URLs if you started `product-service` on a different port.)

## Common commands

```sh
npx nx serve api-gateway            # run gateway in watch mode
npx nx serve notification-service   # run notification service
npx nx serve product-service        # run product service (Redis caching)
npx nx build api-gateway            # production build
npx nx build notification-service
npx nx build product-service
npx nx test api-gateway             # unit tests
npx nx test notification-service
npx nx test product-service
npx nx run-many -t build            # build everything
npx nx run-many -t test             # test everything
npx nx graph                        # visualize the project graph
npx nx affected -t lint test build  # only run tasks affected by changes
```

## Kafka topics

| Topic | Produced by | Consumed by |
| --- | --- | --- |
| `user-created` | `api-gateway` | `notification-service` |
| `user_created_dlq` | `notification-service` (on failure) | `notification-service` |

## Configuration

Service settings are currently hardcoded:

- **Kafka broker:** `localhost:9092` (see `api-gateway/src/app/app.module.ts`, `notification-service/src/main.ts`, and `notification-service/src/app/app.module.ts`)
- **DLQ topic:** `user_created_dlq` (see `notification-service/src/app/app.controller.ts`)
- **Redis:** `localhost:6379` with key prefix `product:<id>` and default TTL `60s` (see `product-service/src/app/app.module.ts`)
- **Service ports:** `process.env.PORT` or `3000`
- **Global route prefix:** `api`

To point at a different broker, Redis instance, or TTL, update the settings in each service's `app.module.ts` (or wire them to environment variables).

## Stopping services

```sh
docker compose down
```
