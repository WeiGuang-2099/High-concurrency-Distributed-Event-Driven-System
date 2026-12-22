# High-Concurrency Auction Platform

[![CI](https://github.com/WeiGuang-2099/High-concurrency-Distributed-Event-Driven-System/actions/workflows/ci.yml/badge.svg)](https://github.com/WeiGuang-2099/High-concurrency-Distributed-Event-Driven-System/actions/workflows/ci.yml)

A real-time auction and ticketing platform built with a distributed event-driven architecture. The system handles two high-concurrency scenarios: **flash auctions** (thousands of users bidding simultaneously) and **ticket rushes** (thousands of users buying limited stock). Both scenarios are protected against overselling and data races using Redis Lua scripts, MySQL optimistic locking, and transactional compensation.

> **Load-tested (k6):** zero oversell under **200 concurrent buyers** (2,000 simultaneous reserve attempts on 100 stock → exactly 100 sold), a Redis-Lua vs pessimistic-lock benchmark showing **~1.5x throughput** at lower tail latency, and a pure-Redis auction-bid path sustaining **thousands of bids/s with no lost bids** — guaranteed by an outbox rather than merely not observed. See [Performance & Load Testing](#performance--load-testing).
>
> **What is proven and what is not:** each guarantee is listed with the test behind it, next to the gaps that are still open, in [Guarantees, Evidence and Known Gaps](#guarantees-evidence-and-known-gaps).

## Screenshots

Lots — every open lot with a live countdown, the one closing soonest first:

![The list of open lots](docs/screenshots/home.png)

A lot — bids are validated atomically by a Redis Lua script; the bid ladder, the price and the bidder's standing update in real time via WebSocket (STOMP) push from the notification service. Bidders appear by paddle number, which is their account id, not by name:

![A lot's page](docs/screenshots/auction-detail.png)

## Tech Stack

| Layer | Technology | Role in this project |
|-------|-----------|---------------------|
| **Language / Framework** | Java 17, Spring Boot 3.2.5 | Application runtime |
| **Microservices** | Spring Cloud 2023.0.1 | Service discovery, config, gateway |
| **Service Discovery** | Netflix Eureka (Spring Cloud Netflix) | Service registry for gateway routing + Feign calls |
| **Centralized Config** | Spring Cloud Config Server | Shared configuration from the `config-repo/` directory (git-backed) |
| **API Gateway** | Spring Cloud Gateway | Allow-list routing ([ADR-0008](docs/adr/0008-gateway-allow-list-and-canonical-paths.md)), JWT authentication, per-user rate limiting (Redis token bucket), CORS |
| **Message Broker (Events)** | Apache Kafka 3.6.1 (KRaft mode) | Domain event propagation (bid placed, stock reserved, order created, etc.) |
| **Message Broker (Delayed)** | RabbitMQ 3 + delayed-message-exchange plugin | Order/reservation timeout (30 min auto-cancel) |
| **Relational DB** | MySQL 8.0 + MyBatis-Plus 3.5.6 | Transactional data (users, auctions, tickets, orders) |
| **In-Memory Store** | Redis 7 | Atomic stock deduction (Lua), atomic bid validation (Lua), token blacklist, hot-auction cache |
| **Document DB** | MongoDB 7 | Append-only event log, CQRS read-side projections |
| **Distributed Transactions** | Application-level saga with forward recovery | Cross-service consistency for auction settlement: reserve the ticket, then create the order, repeated until both exist ([ADR-0010](docs/adr/0010-settlement-goes-forward.md)) |
| **Event Durability** | Transactional outbox — MySQL table (ticket) and Redis Stream (bid) | An accepted write and its event are recorded atomically, so a broker outage cannot lose the event ([ADR-0005](docs/adr/0005-redis-stream-outbox-for-bid-durability.md), [ADR-0007](docs/adr/0007-transactional-outbox-for-mysql-backed-paths.md)) |
| **Observability** | Micrometer Tracing + Brave, Zipkin, ELK 8.12 | Distributed tracing (one trace id shared by Zipkin spans and Kibana logs), structured JSON log aggregation |
| **Frontend** | React 18, TypeScript, React Query, Zustand; hand-written CSS for the bidder pages, Ant Design 5 for the admin pages | SPA with real-time WebSocket notifications |

## Architecture

> **Why it looks like this:** the decisions behind this design — including two that reversed an
> earlier choice — are recorded as [Architecture Decision Records](docs/adr/). Start there for
> *why Redis Lua instead of a row lock* ([0002](docs/adr/0002-redis-lua-for-oversell-protection.md)),
> *why Seata was removed* ([0003](docs/adr/0003-replace-seata-with-compensation-saga.md)), and
> *how an accepted bid is made durable* ([0005](docs/adr/0005-redis-stream-outbox-for-bid-durability.md)).

```
                              ┌──────────────────────────┐
                              │    Frontend (React SPA)   │
                              └────────────┬─────────────┘
                                           │ HTTP / WebSocket
                              ┌────────────▼─────────────┐
                              │   Gateway Service :8080   │
                              │  JWT auth · CORS · TraceId│
                              └───┬────┬────┬────┬────┬───┘
                  ┌──────────────┼────┼────┼────┼────┼──────────────┐
                  │              │    │    │    │    │              │
           ┌──────▼─────┐ ┌──────▼──┐ ┌▼────┴──┐ ┌▼─────┐ ┌────────▼────────┐
           │User Service│ │Auction  │ │Ticket  │ │Order │ │Notification     │
           │   :8086    │ │Service  │ │Service │ │Svc   │ │Service :8084    │
           │register    │ │ :8081   │ │ :8082  │ │:8083 │ │WebSocket push   │
           │login(JWT)  │ │bid(Lua) │ │reserve │ │pay   │ │Kafka consumer   │
           └──────┬─────┘ └──┬──┬───┘ └──┬─────┘ └──┬───┘ └────────┬────────┘
                  │          │  │        │          │              │
                  │     ┌────┘  │        │     ┌────┘              │
                  │     ▼       ▼        ▼     ▼                   │
           ┌──────┴────────────────────────────────────┐           │
           │              Kafka Topics                  │           │
           │  auction-events · ticket-events            │           │
           │  order-events                               │           │
           └─────────────────────┬──────────────────────┘           │
                                 │                                  │
                      ┌──────────▼──────────┐                       │
                      │Event Store Service  │                       │
                      │      :8085          │                       │
                      │ MongoDB append-only │◄──────────────────────┘
                      │ + CQRS projections  │
                      └─────────────────────┘

    ┌─────────────────────────────────────────────────────────┐
    │                    Data Stores                           │
    │  MySQL 8 (5 DBs)  ·  Redis 7  ·  MongoDB 7              │
    │  RabbitMQ 3 (delayed msg)                                │
    └─────────────────────────────────────────────────────────┘
```

### Data Flow: Ticket Purchase (Oversell Prevention)

```
User → Gateway → Ticket Service
                     │
                     ├─ 1. Redis Lua script: atomically check + decrement stock
                     │     (returns immediately if insufficient)
                     │
                     ├─ 2. MySQL transaction: insert reservation + increment reserved_count
                     │     (an UPDATE that only matches while the row has the units)
                     │     + insert StockReservedEvent into the outbox table (same tx)
                     │     └─ If MySQL rolls back, or the UPDATE matches nothing → the
                     │        event row rolls back with it, and Redis is compensated via
                     │        the afterCompletion hook
                     │
                     ├─ 3. OutboxRelay (polls) → publishes to Kafka → stamps sent_at
                     │     └─ Event Store consumes → appends to MongoDB
                     │     └─ Notification Service consumes → WebSocket push
                     │
                     └─ 4. After commit: delayed message to RabbitMQ (30 min timeout)
                           └─ If not confirmed in time → auto-release stock in Redis + MySQL
                           └─ If the release keeps failing → dead-letter queue, never a
                              redelivery loop that stalls the queue
```

### Data Flow: Auction Bid

```
User → Gateway → Auction Service
                     │
                     ├─ 1. Redis Lua script (ONE atomic step): verify auction is ACTIVE
                     │     and bid amount > current highest, update the highest bid hash,
                     │     and XADD the accepted bid to the outbox stream
                     │     └─ Accept and record cannot come apart: 201 is never returned
                     │        for a bid that was not durably recorded
                     │
                     ├─ 2. BidOutboxRelay: XREADGROUP → publish to Kafka → XACK
                     │     └─ Event ids derive from the stream entry id, so a replay
                     │        after a crash is deduplicated, not double-counted
                     │     └─ If previous bidder exists → also publish BidOutbidEvent
                     │
                     └─ 3. Event Store appends to MongoDB
                         Notification Service pushes real-time updates via WebSocket
                         Bid persistor writes the MySQL bid row (dedupes on event id)

Scheduler (every 1s):
  ├─ Activate auctions whose startTime has passed (PENDING → ACTIVE):
  │     write the starting price as the floor in Redis first, the ACTIVE status second
  └─ Close auctions whose endTime has passed
        ├─ close_auction.lua: set the status to CLOSED and return the highest bid, in one step.
        │     Bids are accepted only while ACTIVE, so this is every accepted bid and no later one
        ├─ A bidder in that snapshot → ACTIVE → SETTLING, with that winner and that price.
        │     (A higher bid row in MySQL would override the snapshot; that only exists if
        │     Redis lost state)
        └─ No bidder → mark EXPIRED

Settlement scheduler (every 1s, on a thread of its own, so that closing never waits for it):
  └─ For every lot that is SETTLING and due: reserve the winner's ticket, then create the order
        ├─ Asked again, both services return what they made the first time
        ├─ Both done → SETTLED, publish AuctionSettledEvent
        ├─ Anything failed → nothing is taken back; the attempt is repeated from the start
        │     after 1, 2, 4 ... 60 seconds, by this instance or another one
        └─ No ticket to be had for 35 minutes → SETTLEMENT_FAILED, with nothing held
```

## Project Structure

```
.
├── auction-common/            # Shared DTOs, event classes, exception handling, security context
├── gateway-service/           # API gateway: allow-list routing, JWT verification (RSA public key), rate limiting
├── user-service/              # User registration, login (RSA-signed JWT), profile management
├── auction-service/           # Auction CRUD, atomic bidding (Lua), lifecycle scheduler, settlement saga
├── ticket-service/            # Stock management, atomic reserve/confirm/cancel (Lua), timeout handling
├── order-service/             # Order state machine, mock payment, CAS status transitions, timeout expiry
├── notification-service/      # Kafka event consumers, WebSocket (STOMP) push, notification persistence
├── event-store-service/       # MongoDB append-only event log, CQRS projections, snapshot + replay API
├── frontend/                  # React 18 + TypeScript SPA (React Query, WebSocket; Ant Design on the admin pages)
├── eureka-server/             # Service registry (Netflix Eureka, :8761)
├── config-server/             # Centralized config (Spring Cloud Config, :8888, serves config-repo/)
├── config-repo/               # Centralized configuration served by config-server
├── deploy/                    # MySQL init scripts, RabbitMQ image, Logstash pipeline
└── docker-compose.yml         # Infrastructure: MySQL, Redis, MongoDB, Kafka, RabbitMQ, ELK, Zipkin
```

## Core Technical Highlights

### 1. Atomic Stock Deduction with Redis Lua + MySQL Compensation

Ticket oversell prevention uses a two-layer approach:

- **Redis Lua script** (`reserve_ticket.lua`) performs an atomic check-and-decrement. If `stock < quantity`, it returns immediately without modifying state. This handles thousands of concurrent requests with zero oversell.
- **MySQL transaction** then creates the reservation record and increments `reserved_quantity` with an `UPDATE` that only matches while the row still has the units (`... WHERE total - reserved - sold >= ?`). Redis decides who gets in; MySQL has the last word. If Redis ever admits a request the row cannot cover, the request is refused, and a `CHECK` constraint on the table backs the same rule against any statement that does not go through the service.
- If the MySQL transaction fails and rolls back, a `TransactionSynchronization.afterCompletion` hook compensates Redis by incrementing the stock back. The compensation runs **after** the MySQL commit/rollback decision, so a reserve that fails in MySQL gives its Redis stock back rather than leaking it.
- **Every path that takes stock answers to that `UPDATE` and is counted in Redis**, because a ticket type can be an auction lot and on general sale at once. The auction settlement does the two in the other order: MySQL decides, and Redis is told after the commit. A buyer who is turned away because the count in Redis is too low can live with that. A winner would lose the lot over it ([ADR-0010](docs/adr/0010-settlement-goes-forward.md)).

### 2. Atomic Bid Validation with Redis Lua

The `place_bid.lua` script checks auction status (`ACTIVE`) and validates the bid amount exceeds the current highest in a single atomic Redis operation. This prevents race conditions where two bids arrive simultaneously and both see the same "current highest" value.

### 3. Dual Message Broker Architecture

- **Kafka** carries all domain events (`auction-events`, `ticket-events`, `order-events`). Producers use idempotent delivery (`acks=all`, `enable.idempotence=true`), consumers use manual acknowledgment with dead-letter topics.
- **RabbitMQ** with the `rabbitmq_delayed_message_exchange` plugin handles time-delayed operations: order payment timeout (30 min) and ticket reservation expiry. When a delayed message fires, the consumer checks if the reservation/order is still pending before releasing stock.

### 4. Event Log with MongoDB + CQRS Projections

The `event-store-service` maintains an append-only event log in MongoDB. This is an event log
with CQRS read models, not event sourcing in the strict sense: MySQL and Redis remain the source
of truth for the write side, the log is derived from what the services publish to Kafka, and no
service rebuilds its own state from it. Replay exists for audit and debugging.

- **EventStoreConsumer** subscribes to all Kafka topics and appends every domain event with a monotonically increasing sequence number per aggregate. Idempotency is enforced via a unique index on `eventId`.
- **Projection consumers** (separate consumer groups) build materialized views: bid history, order timeline, stock movement log, auction summary.
- **Snapshot + Replay**: every 100 events per aggregate, a snapshot is stored. The `/api/admin/events/replay/{aggregateType}/{aggregateId}` endpoint reconstructs aggregate state from the latest snapshot plus subsequent events.
- **Query API** (`/api/event-store/*`) reads exclusively from projections, never touching the write-side event stream.

## Guarantees, Evidence and Known Gaps

What the system claims, what backs each claim, and where a claim does not hold yet. A row
moves to "Holds" only when a test that fails without the fix is in the repository.

| Guarantee | Status | Evidence |
|-----------|--------|----------|
| Stock is not oversold, whichever path takes it: a buyer's reserve, an auction settlement, both at once, or a statement run by hand | Holds. The benchmark-only pessimistic endpoint leaves Redis out on purpose, which costs accuracy in Redis but not correctness (see below) | `ConcurrentReserveIT`, `StockArbiterIT`, `SettleReservationIT`, the `CHECK` constraints on `ticket_stock`, k6 `ticket-rush.js` |
| An accepted bid is not lost (201 means durably recorded) | Holds, bounded by Redis AOF `everysec`: a hard Redis crash can lose up to about a second | `BidOutboxIT`, k6 `auction-bid.js` post-run invariant |
| A ticket event is published if and only if its business change committed | Holds | `OutboxIT` (the mechanism), `OutboxRelayScheduleIT` (the scheduled relay actually running) |
| A consumed event is either handled or dead-lettered, never skipped | Holds for event-store and notification | `EventStorePipelineIT`, `ProjectionErrorHandlingTest`, `NotificationPipelineIT` |
| Read-model projections are idempotent under redelivery | Holds | `ProjectionIdempotencyIT` |
| Timed-out reservations give their stock back | Holds | `StockReleaseTimeoutIT` |
| Per-user rate limit on the reserve and bid routes | Holds | `GatewayRateLimitIT` (including the two ways around the limiter that used to work), k6 `gateway-rate-limit.js` |
| Through the gateway, only the listed (method, path) pairs reach a service; service-to-service endpoints, reservation confirm and the benchmark endpoint do not | Holds at the gateway. The service ports themselves trust any caller (see below) | `GatewayAllowListIT` |
| On the push channel a client can only listen, and only after signing in: whatever it tries to publish is refused and reaches nobody. The ticket topics do not say who reserved, or which reservation it was | Holds. The token is checked when a session opens and not again, and knowing the random id of an open session is enough to take it over (see below) | `StompPushAuthIT` (hand-written STOMP frames and real Kafka events, against the whole service) |
| A user can go the whole way through the gateway: register, buy a ticket at its listed price and pay, bid, win, pay, and be notified at each step | Holds, with one step missing: the auction winner's ticket is never issued (see below) | `scripts/golden-path.mjs`, run by hand against a running stack, not in CI. It reports the missing step as a known gap |
| The highest accepted bid wins the auction, however far the MySQL bid table is behind at the close | Holds, bounded by the same Redis durability as an accepted bid ([ADR-0009](docs/adr/0009-winner-from-the-closing-snapshot.md)) | `AuctionCloseIT` (the scheduler on its real schedule, with the bid consumer stopped), `AuctionLifecycleSchedulerTest`, `AuctionCloserTest`, `AuctionStateWarmerTest`, `PlaceBidRequestValidationTest`, k6 `auction-close.js` |
| A lot that closed with a winner ends with exactly one order for them and one ticket held, whatever failed on the way. If there is no ticket to be had it ends as `SETTLEMENT_FAILED`, with nothing held | Holds ([ADR-0010](docs/adr/0010-settlement-goes-forward.md)). What becomes of the ticket after that does not (see the gap on issuing it) | `SettlementRecoveryIT` (the schedulers on their real schedule, with the services behind them down, failing after the fact, hanging or refusing), `SettleReservationIT` and `AuctionOrderIT` (repeated and simultaneous requests), `SettlementSchedulerTest`, `SettlementServiceTest`, `loadtest/settlement-outage.mjs` |
| A payment takes effect exactly once | **Does not hold yet** | unit tests only |

Known gaps, found in a full review of this codebase and not fixed yet:

- **A settlement that is given up tells nobody but the log.** The page of a lot that ends as
  `SETTLEMENT_FAILED` says that the sale is on hold, but there is no event and no notification, so
  the winner learns it by looking, and the event store goes on showing the lot as `ACTIVE`.
- **A lot can name a ticket type that does not exist.** Creating an auction does not ask
  ticket-service. Such a lot is won like any other and ends as `SETTLEMENT_FAILED` 35 minutes
  after its close.
- **A bid can be accepted without its bidder being told.** The Redis client gives up after
  200 ms. If that happens while the bid script is running, the request is answered 500 and
  Redis may have applied the bid all the same: it counts, and can win. The load test session
  for ADR-0009 met this 15 times in about 168,000 requests, all in its first leg. Nothing tells
  the bidder afterwards.
- **Payment.** The result of the `PAYING → PAID` compare-and-set is not enforced.
- **The pessimistic-lock benchmark endpoint does not tell Redis.** `reserve-pessimistic` exists
  only for the head-to-head load test and takes stock from MySQL alone. After it has run on a
  ticket type, Redis over-reports that type: the normal reserve then lets requests in that the
  guarded `UPDATE` refuses. Nothing is oversold, but each such request costs a MySQL round trip
  until the service restarts and rebuilds the counters. The gateway does not route the endpoint.
- **Redis and MySQL are reconciled only at startup.** If the two counters drift while the service
  runs, nothing corrects Redis until the next restart. A buyer whom Redis lets in and MySQL
  refuses leaves a `WARN` in the log, which also happens once in a while when an auction settles
  at that moment.
  Drift in that direction (Redis too high) cannot oversell. Drift the other way (Redis too low)
  leaves tickets unsold, and nothing reports it. An auction winner gets theirs all the same,
  because the settlement asks MySQL.
- **An auction win is never turned into an issued ticket.** Settlement reserves the lot's ticket
  and creates the winner's order, but that order does not carry the reservation, so paying it
  confirms nothing: the lot stays `reserved` and never becomes `sold`. Nor does anything release
  that reservation if the winner does not pay. Buying a ticket directly does not have this
  problem. `scripts/golden-path.mjs` checks for it on every run and will fail the day it starts
  working, as a reminder to move this line.
- **The order amount is supplied by the client.** A ticket type now has a stored price, and the
  purchase page sends price times quantity. But `POST /api/orders` still takes the amount from
  the request and does not compare it with the reservation it names. The gateway no longer
  routes reservation confirm, so a ticket cannot be had with no order at all, but a client that
  skips the page can have it for any positive amount.
- **Auction times carry no zone.** `startTime` and `endTime` travel as local date-times and the
  auction service reads them in its JVM's zone. A browser in another zone would create
  auctions shifted by the difference, and would show a closed auction's times shifted too. The
  bidder pages take the countdown, the hammer time and the opening time of a lot that has not
  closed from `remainingSeconds` instead, so those are right in any zone. Notification and
  payment times are local date-times as well. Everything has run on one machine so far; a
  deployment has to pin the zone or move the API to instants. Bid times are instants already.
- **The bid push carries the full username.** `GET /api/auctions/{id}/bids` masks bidder names
  (`a***e`), but the `/topic/auction/{id}` message that announces each bid to everyone watching
  the lot carries `bidderName` unmasked. The bidder pages show paddle numbers and never display
  the name, but the masking protects nothing until the push is masked as well.
- **A push session outlives its token.** The JWT is checked when the session opens and not
  again, so the session stays open after the token expires. A token revoked by signing out still
  opens new sessions until it expires: the list of revoked tokens is in Redis, and
  notification-service does not read it. Either way the session can only listen.
- **A push session belongs to whoever knows its id.** SockJS puts a random session id in the URL
  (`/ws/notifications/{server}/{session}/websocket`) and hands a live session over to a second
  connection that asks for the same id, without a token. The second client then hears what the
  first one subscribed to, and the first hears nothing more. The frontend asks for ids of 32
  random characters (160 bits), too long to guess, but a URL is not a place for a secret. A plain
  WebSocket endpoint would not have the problem.
- **No page lists the events with tickets on sale.** `/tickets/{eventId}` is reached by URL
  (the seed script prints the ones it creates). The admin dashboard shows auction figures only:
  there is no endpoint that lets an admin read other users' orders.
- **Service ports trust their caller.** The gateway is the only place identity is checked. A
  service believes `X-User-Id` from anyone who can reach its port, and the internal endpoints
  need no header at all. Only the network keeps a client away from them, and this project has
  only been run locally.
- **The event-store API has no authorisation of its own**, so the gateway does not route it. It
  is reachable on the service port only.
- **Order and auction lifecycle events** are still published after their MySQL write, without
  an outbox. An event is lost if the service dies in between, or if Kafka is away for longer than
  the sender waits. That is two minutes if the service has been sending until then, and five
  seconds in auction-service if it has not, because the job that closes lots must not stand
  still. A winner can then have an order, see it on the page, and get no notification.
- **Notifications are not idempotent.** A redelivered event stores a second notification row.
- **The JWT signing keystore** under `user-service/src/main/resources/keys/` is a development
  key committed for local runs. A deployment must supply its own.

## Performance & Load Testing

The two hot write paths — ticket reserve (flash sale) and auction bid — are load-tested with [k6](https://k6.io). Service benchmarks hit the service **in isolation** on a single laptop (Java 21, Tomcat, HikariCP) with MySQL / Redis / Kafka / RabbitMQ in Docker — isolating the service under test from gateway, JWT, and other JVMs is the correct setup for a benchmark. **Full methodology, environment, and raw metrics: [loadtest/REPORT.md](loadtest/REPORT.md).**

| Scenario | Setup | Result |
|----------|-------|--------|
| **Oversell correctness** | 200 concurrent VUs · 2,000 reserve attempts on 100 stock | **Exactly 100 sold, 0 oversold, 0 server errors** · p99 683 ms · ~921 req/s |
| **Two paths to one stock** | 200 VUs · 2,000 attempts on 100 stock, half through the public reserve and half through the auction settlement reserve | **Exactly 100 held (63 buyers + 37 settlements), Redis == MySQL** · the same run on the build before the fix held 149 and reported no error |
| **Sustained throughput** | 200 VUs · 10,000 reserves on one hot stock row | **10,000 / 10,000 succeeded, 0 oversold** · ~261 req/s · p99 1.17 s |
| **Optimistic vs pessimistic** | 50 VUs · 8,000 reserves · Redis-Lua vs `SELECT … FOR UPDATE` | **Redis-Lua ~282 req/s vs pessimistic ~185 req/s (~1.5x)** · both 0 oversold |
| **Auction bid throughput** | 200 VUs · 20,000 bids on **one** auction (pure-Redis Lua CAS, async outbox→Kafka→MySQL persistence) | **~2,400–3,560 bids/s** depending on machine state, p95 71 ms, 0 errors · **0 lost bids** · Redis == MySQL snapshot == max bid row |
| **Closing mid-rush** | 100 VUs bid on one auction until refused; the auction ends on its own clock about 12 s in | **The winner's bid was the highest amount any client was answered 201 for, in both runs** (210.65 of 1,722 accepted; 258.87 of 2,383) · the same run on the build before the fix gave the lot to a lower bid both times (125.14 with 146.84 accepted; 130.86 with 176.79 accepted) |
| **Settling through an outage** | 50 auctions end in the same second and order-service answers 503 for the next 20 s | **50 of 50 winners have their order 17 s after the outage, and no ticket was given back** · the same run on the build before the fix left all 50 without an order and marked as settled |
| **Settling with slow services** | The same 50, with ticket-service and order-service taking 1 s to answer | **Every auction closed within 0.7 s of its end** · before, the last one took bids for another 101.5 s |
| **Gateway rate limiting** | Through the gateway: 1 user at 30 req/s vs 5 users at 2 req/s each (per-user Redis token bucket: 5/s + burst 10) | **Abuser: 106 of 601 passed (theory 110), 495 got 429; compliant users: zero 429s** |

- **Oversell is verified by a post-run invariant** (`reserved + sold ≤ total`), not assumed — and on every recorded run the Redis decrement count matched MySQL's `reserved_quantity`, so the two stores stayed in step under saturation.
- **The oversell proof used to drive one door.** Stock is also taken when an auction settles, and a ticket type can be a lot and on sale at once. Driving both at the same time oversold the previous build by 49 on 100 with no error anywhere; the fix (one arbiter for every path, a guarded `UPDATE`, `CHECK` constraints) cost nothing this machine could measure in a same-session A/B. See Scenario 7 in the report.
- **The bid test never let its auction end.** `auction-bid.js` proves that accepted bids are not lost, on an auction that stays open for two hours. Who wins is decided at the close, where the consumer that fills MySQL is seconds behind under this load, and the old close asked MySQL. `auction-close.js` ends the auction mid-rush and compares the winner with what the clients were told ([ADR-0009](docs/adr/0009-winner-from-the-closing-snapshot.md)).
- **Every auction in these tests used to end with healthy services behind it.** `settlement-outage.mjs` ends fifty at once while they are down, slow, or lose an answer, and compares what the winners are left with ([ADR-0010](docs/adr/0010-settlement-goes-forward.md), Scenario 9 in the report). Running the real services with Kafka stopped then showed that a lot could stay open for a minute after its end for that reason too.
- **The optimistic/pessimistic comparison quantifies a design tradeoff:** moving the contention check into a Redis Lua script shortens how long each request holds the MySQL row lock, yielding ~1.5x throughput over `SELECT … FOR UPDATE` at equal correctness.
- **The bid path shows the other end of the spectrum (~10x the reserve success path):** a reserve success writes MySQL synchronously on the request thread (~261 req/s); a bid touches only Redis (Lua compare-and-set on the highest-bid hash) and defers durability to an outbox → relay → Kafka → consumer → MySQL. The post-run invariant proves the deferral is safe: every accepted bid reached MySQL and all three views of the highest price converged.
- **The bid throughput is a range, not a number, and the range is the honest part.** Adding the outbox looked like a 30% regression against the previously recorded ~3,560 bids/s — until the old code was re-measured *in the same session* and scored 2,512–3,004 on the same loaded laptop. The outbox's cost is below this machine's run-to-run noise; the ~3,560 reflects a cleaner machine, not a faster design. Only ~4% of requests (the accepted ones) reach the outbox write at all. Numbers here are only comparable within a session — see [Scenario 6](loadtest/REPORT.md).

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Java 17 (for building services)
- Node.js 18+ (for frontend development)
- ~10 GB free RAM for all containers

### Start Infrastructure

```bash
docker-compose up -d
```

This starts 9 containers: MySQL, Redis, MongoDB, Kafka (KRaft), RabbitMQ, Zipkin, Elasticsearch, Logstash, Kibana. Wait ~2 minutes for all health checks to pass.

### Build and Run Services

```bash
# Build all services
mvn clean package -DskipTests

# 1. Start the registry and the config server first (from the repo root, so the
#    config server finds config-repo/)
java -jar eureka-server/target/eureka-server-1.0.0-SNAPSHOT.jar
java -jar config-server/target/config-server-1.0.0-SNAPSHOT.jar

# 2. Run each business service (in separate terminals)
java -jar user-service/target/user-service-1.0.0-SNAPSHOT.jar
java -jar auction-service/target/auction-service-1.0.0-SNAPSHOT.jar
java -jar ticket-service/target/ticket-service-1.0.0-SNAPSHOT.jar
java -jar order-service/target/order-service-1.0.0-SNAPSHOT.jar
java -jar notification-service/target/notification-service-1.0.0-SNAPSHOT.jar
java -jar event-store-service/target/event-store-service-1.0.0-SNAPSHOT.jar
java -jar gateway-service/target/gateway-service-1.0.0-SNAPSHOT.jar
```

### Observability

Every service is instrumented with **Micrometer Tracing + Brave**. Each request gets a
trace id that propagates across the gateway and all Feign calls (B3 headers) and is reported
to **Zipkin** as a span tree. In the servlet services the trace id is also injected into the
SLF4J MDC, so the **same trace id** appears in both the Zipkin trace and the structured logs
(grab a trace id from Zipkin, search it in Kibana to see that request's logs across services).

> Note: the gateway is reactive (Spring Cloud Gateway / WebFlux), where the trace context
> lives in the Reactor context rather than a thread-local. It still creates and reports spans
> to Zipkin and propagates B3 downstream, but its own log lines do not carry the MDC trace id.

Logs are JSON via a shared `logback-spring.xml` (in `auction-common`, inherited by all
services). To ship them to ELK, start the services with the `elk` profile so the Logstash
appender is active (Logstash → Elasticsearch `auction-logs-*` → Kibana):

```bash
java -jar user-service/target/user-service-1.0.0-SNAPSHOT.jar --spring.profiles.active=elk
```

Without the profile, logs stay on the console (so a missing Logstash never spams reconnect
errors). The tracing endpoint and sampling live in `config-repo/application.yml`, served to
every service by the config server.

### Run Frontend

```bash
cd frontend
npm install
npm run dev
```

To look at the pages without starting any of the services, run the demo mode instead:

```bash
npm run dev:demo      # http://localhost:5174
```

In demo mode nothing leaves the browser: `frontend/src/demo` answers the API calls from memory,
plays three scripted bidders and draws the ticket stock down. It follows the services' rules
closely enough to show the pages working and is not evidence of anything about the backend.
Any username and password sign in, and a reload starts it over. A normal build
(`npm run build`) contains none of this code.

### Check the Golden Path and Load Demo Data

With the infrastructure and the services up (the frontend is not needed for the first one):

```bash
# end-to-end smoke test through the gateway, about half a minute; exits non-zero on a failure
node scripts/golden-path.mjs
# seven open auctions with bids on them and two events with tickets on sale
node scripts/seed-demo.mjs
```

`golden-path.mjs` plays three users and the admin through both journeys (buy a ticket and pay;
bid, win and pay), checks the stock counters, the orders, the notifications and the WebSocket
bid pushes, and prints one line per step. A step marked `gap` is a known defect listed under
[Known Gaps](#guarantees-evidence-and-known-gaps); it does not fail the run. Each run creates
its own users, event and auction, so it can be repeated on a database that already has data.

`seed-demo.mjs` goes through the same public API as the admin pages. Its auctions are timed
from the moment it runs: the first closes after about four minutes, so there is a settlement to
watch, and the last after two days. It prints the URLs to open and does nothing while a
previous round is still open (`--again` starts another round anyway).

Both scripts need Node 18+ and no `npm install`; the WebSocket check needs Node 22+ and is
skipped with a note on older versions. They read `GATEWAY_URL`, `ADMIN_USERNAME` and
`ADMIN_PASSWORD` from the environment and default to the local stack and the seeded admin.

A MySQL volume created before ticket types had a price lacks the `ticket_stock.price` column,
because the init scripts only run on an empty volume. Either start over with
`docker-compose down -v`, or keep the data and add the column:

```sql
ALTER TABLE ticket_db.ticket_stock
  ADD COLUMN price DECIMAL(10, 2) NOT NULL DEFAULT 0.00 AFTER ticket_type;
```

The same goes for the two `CHECK` constraints that keep a stock row from being oversold. The
service does not depend on them, but a volume created before they existed does not have that
last line of defence until they are added:

```sql
ALTER TABLE ticket_db.ticket_stock
  ADD CONSTRAINT chk_ticket_stock_non_negative
    CHECK (total_quantity >= 0 AND reserved_quantity >= 0 AND sold_quantity >= 0),
  ADD CONSTRAINT chk_ticket_stock_not_oversold
    CHECK (reserved_quantity + sold_quantity <= total_quantity);
```

MySQL refuses the statement if a row already breaks one of them, which is worth knowing about.

Settlements that can be repeated ([ADR-0010](docs/adr/0010-settlement-goes-forward.md)) need new
columns in three databases. The services do not work without them:

```sql
ALTER TABLE auction_db.auction
  MODIFY COLUMN status ENUM('PENDING', 'ACTIVE', 'SETTLED', 'EXPIRED', 'SETTLING', 'SETTLEMENT_FAILED')
    NOT NULL DEFAULT 'PENDING',
  ADD COLUMN settle_attempts INT NOT NULL DEFAULT 0 AFTER winner_id,
  ADD COLUMN settle_next_at DATETIME(3) DEFAULT NULL AFTER settle_attempts,
  ADD COLUMN settle_refused_since DATETIME(3) DEFAULT NULL AFTER settle_next_at,
  ADD INDEX idx_auction_status_settle_next_at (status, settle_next_at);

ALTER TABLE ticket_db.reservation
  ADD COLUMN auction_id BIGINT DEFAULT NULL AFTER user_id,
  ADD UNIQUE KEY uk_reservation_auction_id (auction_id);

ALTER TABLE order_db.orders
  ADD COLUMN auction_id BIGINT GENERATED ALWAYS AS (IF(type = 'AUCTION', reference_id, NULL)) VIRTUAL
    AFTER reference_id,
  ADD UNIQUE KEY uk_orders_auction_id (auction_id);
```

The last one fails if an auction already has two orders, which the old code could produce. This
lists them; settle on one of the two before trying again, because order-service refuses to make
auction orders without the key:

```sql
SELECT reference_id AS auction_id, GROUP_CONCAT(id, ' ', status) AS orders
FROM order_db.orders WHERE type = 'AUCTION' GROUP BY reference_id HAVING COUNT(*) > 1;
```

The three services have to change together: stop auction-service first and start it last. With an
older ticket-service behind it, it would take another ticket at every repeat.

### Failed Settlements

A lot that closed with a winner is `SETTLING` until the winner's order exists. After a failure the
attempt is repeated by itself, for as long as it takes. This shows what is waiting, and since when
ticket-service has been refusing a ticket:

```sql
SELECT id, winner_id, settle_attempts, settle_next_at, settle_refused_since
FROM auction_db.auction WHERE status = 'SETTLING';
```

It is given up in one case, for want of a ticket. A buyer can hold a ticket for 30 minutes without
paying, so "out of stock" is taken for final after 35 minutes of it. A lot that names no ticket
type is given up at once. The lot is then `SETTLEMENT_FAILED` and the service logs that at `ERROR`.
No ticket is held for it and no order exists, so nothing has to be cleaned up. To settle it after
all, create a ticket type that has a ticket and put the lot back with it:

```sql
UPDATE auction_db.auction
SET status = 'SETTLING', ticket_type_id = ?
WHERE id = ? AND status = 'SETTLEMENT_FAILED';
```

Lots that a version before this one left `SETTLED` without an order are not picked up by
themselves. The same statement puts one back if it asks for `status = 'SETTLED'`.

If the log says at `ERROR`, minute after minute, that an attempt failed because of a conflict
(409), the auction has an order for another winner or another price. That is never resolved by
repeating it, and nothing in the service produces it: somebody has to look at the two rows.

### Access Points

| Service | URL |
|---------|-----|
| Frontend | http://localhost:5173 |
| API Gateway | http://localhost:8080 |
| Eureka Dashboard | http://localhost:8761 |
| Zipkin UI | http://localhost:9411 |
| Kibana | http://localhost:5601 |
| RabbitMQ Management | http://localhost:15672 (guest/guest) |

### Service Port Allocation

| Service | Port |
|---------|------|
| gateway-service | 8080 |
| auction-service | 8081 |
| ticket-service | 8082 |
| order-service | 8083 |
| notification-service | 8084 |
| event-store-service | 8085 |
| user-service | 8086 |
| eureka-server | 8761 |
| config-server | 8888 |

## API Overview

Clients talk to the gateway on `:8080`. It routes an explicit list of (method, path) pairs,
which is every row below except the ones marked "not routed"; anything else is 404. A path has
to be in canonical form: `;`, percent-encoding, empty segments, `.` or `..` segments and a
trailing slash are answered with 400. The reasons are in
[ADR-0008](docs/adr/0008-gateway-allow-list-and-canonical-paths.md).

All API responses use a unified envelope:

```json
{
  "code": 200,
  "message": "success",
  "data": { ... },
  "timestamp": "2026-05-21T10:30:00Z",
  "traceId": "abc123"
}
```

### User Service (`/api/users`)

| Method | Endpoint | Description | Auth |
|--------|----------|-------------|------|
| POST | `/register` | Register a new user | Public |
| POST | `/login` | Login, returns RSA-signed JWT | Public |
| POST | `/logout` | Logout, adds token JTI to Redis blacklist | Required |
| GET | `/me` | Get current user profile | Required |
| PUT | `/me` | Update profile (email) | Required |

### Auction Service (`/api/auctions`)

| Method | Endpoint | Description | Auth |
|--------|----------|-------------|------|
| GET | `/` | List auctions (paginated) | Required |
| GET | `/hot` | Get hot auctions (Redis cached) | Required |
| GET | `/{id}` | Get auction details | Required |
| POST | `/{auctionId}/bids` | Place a bid (atomic Lua validation) | Required |
| GET | `/{auctionId}/bids` | Bid history (username masked) | Required |
| POST | `/api/admin/auctions` (full path) | Create auction | Admin |

### Ticket Service (`/api/tickets`)

| Method | Endpoint | Description | Auth |
|--------|----------|-------------|------|
| GET | `/events/{eventId}` | Get stock for an event | Required |
| POST | `/reserve` | Reserve tickets (atomic Lua deduction) | Required |
| POST | `/{reservationId}/confirm` | Confirm reservation | Not routed. order-service calls it after payment |
| DELETE | `/{reservationId}` | Cancel reservation | Not routed. order-service calls it; a client cancels the order instead |
| POST | `/api/admin/tickets` (full path) | Create a ticket type for an event: name, quantity and price per ticket | Admin |

### Order Service (`/api/orders`)

| Method | Endpoint | Description | Auth |
|--------|----------|-------------|------|
| POST | `/` | Create order from ticket reservation | Required |
| GET | `/{id}` | Get order details | Required |
| GET | `/` | List user's orders | Required |
| POST | `/{id}/pay` | Pay order (mock payment, 95% success rate) | Required |
| POST | `/{id}/cancel` | Cancel order | Required |

### Event Store Service (`/api/event-store`)

| Method | Endpoint | Description | Auth |
|--------|----------|-------------|------|
| GET | `/auctions/{id}/history` | Bid history projection | Not routed |
| GET | `/orders/{id}/timeline` | Order status timeline | Not routed |
| GET | `/stock/{eventId}/movements` | Stock movement log | Not routed |
| POST | `/api/admin/events/replay/{aggregateType}/{aggregateId}` (full path) | Replay aggregate state | Not routed |

These four have no authorisation of their own (no ownership check, no role check), so the
gateway does not route them. They answer on the service port, `:8085`, for local inspection.

### Notification Service (`/api/notifications`)

| Method | Endpoint | Description | Auth |
|--------|----------|-------------|------|
| GET | `/` | List notifications | Required |
| PUT | `/{id}/read` | Mark notification as read | Required |

Real-time notifications are pushed over STOMP on a SockJS endpoint, `/ws/notifications`, reached
through the gateway (`http://localhost:8080/ws/notifications`). A browser cannot attach an
`Authorization` header to the handshake, so these routes are public at the HTTP layer and the
JWT is checked on the frame that opens the session: `CONNECT`, or `STOMP`, which the protocol
defines as the same thing. After that a client can subscribe to destinations under `/topic/`,
each by its full name, and do nothing else. Whatever it tries to publish is refused, and so is a
subscription to a pattern such as `/topic/**` or to anything outside `/topic/`: the client gets an
`ERROR` frame and the connection is closed.

Topics are shared by everyone signed in, so they are meant to carry only what the API shows to
everyone signed in (the bidder's name in the bid push is the exception, see the known gaps).
Messages about a lot name accounts by id, which is the paddle number. Messages about reservations
say how many tickets moved and not whose they are. A confirmation concerns one buyer and nobody
else, so it is not pushed at all: it is stored as a notification for that buyer, read from
`GET /api/notifications`.

## Testing

### Unit Tests

267 unit tests across 6 services, all passing. The count is what JUnit reports, so each case
of a parameterised test counts once; most of the gateway's are of that kind (one case per path
shape).

| Service | Test File | Tests | Coverage |
|---------|-----------|-------|----------|
| user-service | `UserServiceImplTest` | 15 | Register, login (success/invalid credentials), profile, update, logout, token blacklist |
| auction-service | `BidServiceImplTest` | 5 | Bid acceptance/rejection (Lua), outbox stream passed as a KEY with the bid context |
| auction-service | `BidOutboxRelayTest` | 5 | Event construction from outbox entries, ids derived from the stream id (replay must dedupe), no ack when the send fails |
| auction-service | `AuctionServiceImplTest` | 9 | Auction creation, validation, listing, detail retrieval; the created event carries the real start and end instants |
| auction-service | `AuctionResponseTest` | 2 | Time left is measured in the zone the service reads its dates in (run in a non-UTC zone) |
| auction-service | `BidHistoryServiceImplTest` | 9 | Username masking (6 length cases), bid history query, bid time returned as an instant |
| auction-service | `SettlementServiceTest` | 13 | The two calls and what they carry; which answers mean "there is no ticket" and which mean "nobody knows"; a failed order call is never a reason to give up; a lot without a ticket type asks nobody |
| auction-service | `SettlementSchedulerTest` | 13 | What becomes of an attempt: a lost claim is left alone, a lot is announced once, the wait doubles up to a minute, a refusal is final only after every unpaid hold has lapsed, one lot that goes wrong does not stop the next |
| auction-service | `AuctionStateWarmerTest` | 5 | Rebuilding Redis bidding state from MySQL on startup, highest bid before status |
| auction-service | `AuctionLifecycleSchedulerTest` | 10 | Opening writes the floor before the status. At the close the snapshot names the winner; a lower bid row does not lower it and a higher one raises it; missing Redis state falls back to the bid table and is not read as "no bids"; one auction that cannot be closed does not stop the others; a lot is not closed while it is being opened |
| auction-service | `AuctionCloserTest` | 6 | Reading the close script's answer: a winner, nobody bid, no state at all, and an unreadable snapshot is an error instead of an empty auction |
| auction-service | `PlaceBidRequestValidationTest` | 4 | A bid amount is positive and fits `DECIMAL(10, 2)`: no ninth integer digit, no third decimal |
| auction-service | `CreateAuctionRequestValidationTest` | 1 | A lot has to name its ticket type |
| ticket-service | `TicketStockServiceImplTest` | 29 | Reserve (success/out-of-stock/not-found/not-ready, and refused by the MySQL guard after Redis let it in), confirm (and a stock row that is not holding the units), cancel, a settlement reserve asks MySQL and tells Redis after the commit, a repeated one touches no stock, stock calculation, price stored and returned |
| ticket-service | `CreateTicketRequestValidationTest` | 4 | A ticket type needs a price that is positive and fits the column |
| order-service | `OrderServiceImplTest` | 30 | Create, pay (success/failure/idempotent/CAS), cancel, expire, state machine transitions |
| event-store-service | `EventStoreConsumerTest` | 3 | Append failure propagates (retry/DLT), never ack-and-drop |
| event-store-service | `ProjectionErrorHandlingTest` | 8 | Each projection: a write failure must propagate and must not ack |
| gateway-service | `CanonicalPathFilterTest` | 60 | Which raw paths count as canonical; `;`, `%`, empty and dot segments, a trailing slash are refused |
| gateway-service | `InternalApiBlockFilterTest` | 23 | An `internal` segment is refused however it is spelled (`;x`, `%69`, another case, inside a forwarded prefix) |
| gateway-service | `ConnectionHeaderFilterTest` | 6 | A client cannot have a forwarded header removed by naming it in `Connection` |
| gateway-service | `FallbackHandlerTest` | 5 | No matching route is 404; a real failure is still 503 |
| gateway-service | `ConfigRepoLeavesRoutingAloneTest` | 2 | `config-repo/` carries no gateway routing key, and the check sees keys of any value type |

```bash
mvn test
```

### Frontend Tests

29 tests, run by Vitest without a browser.

| Test File | Tests | Coverage |
|-----------|-------|----------|
| `src/lib/websocket.test.ts` | 13 | The push connection against a fake server. After a loss, however long, every topic is subscribed again and what is on screen is read again; a sign-out or an expired token ends the attempts |
| `src/components/auction/afterTheHammer.test.tsx` | 6 | What the lot page says after the close: a winner is sent to their order only once there is one, and told to wait or that there is nothing to pay until then; nobody else is told of a sale that is not complete |
| `src/pages/livePages.test.tsx` | 10 | The lot, ticket and order pages keep what they show when it cannot be read again, and say so when it could never be read; the ticket page asks for no topic the server would refuse |

```bash
cd frontend
npm test
```

### Integration Tests (Testcontainers)

285 tests across 16 classes, run by `mvn verify` against real MySQL / Redis / Kafka / MongoDB /
RabbitMQ containers; 163 of them are the cases of `GatewayAllowListIT`, one per path or
endpoint. These exist because the failures worth catching here are the ones a mock cannot have:
at-least-once redelivery, a dead consumer, a broker that is down.

Two of them exist because a component passed its own tests while never running in the real
service. The ticket outbox relay had a test that called it by hand, and no scheduler was enabled
to call it in production. The notification listeners had no test at all, and a listener factory
in the wrong ack mode dead-lettered every record before the handler ran. Both services started
cleanly and logged nothing. `OutboxRelayScheduleIT` and `NotificationPipelineIT` drive each
component through its real trigger and assert only on the observable result.

The gateway had the same problem in a third form. `GatewayRateLimitIT` switched the discovery
locator off in its own properties, so it tested a gateway production did not run, and the
locator's routes went around the limiter it was testing. `GatewayAllowListIT` boots the shipped
configuration, adds what the config server would serve, and sends its requests over a raw
socket, because the usual test clients tidy a path such as `/api/tickets//reserve` before it
leaves the JVM. After the fix each change was reverted on its own to check that a test failed;
one test did not, and turned out to be blind to the exact value it was written to catch.

`StompPushAuthIT` writes its STOMP frames by hand for the same reason. A client library opens
with `CONNECT` and waits for the answer, so it cannot send the frames that mattered most:
`STOMP`, which opened a session with no token, and a `SEND` before any session was open, which
was broadcast to everyone watching the lot. Nor can it put several frames in one message. The
first version of the fix refused a bad frame, and the server then went on to the next one: a
`CONNECT` there opened a session that outlived its connection, ready for anyone who asked for its
id. No test noticed. A review did, and the case is a test now.

| Service | Test | What it pins down |
|---------|------|-------------------|
| ticket-service | `ConcurrentReserveIT` | 200 threads vs 100 stock: zero oversell, Redis == MySQL |
| ticket-service | `StockArbiterIT` | A settlement and a buyer cannot both have the last ticket; the MySQL guard refuses when Redis over-reports; the table refuses an oversold row; a confirm fails whole if the row is not holding the units; both paths at once on one ticket type sell exactly the stock |
| ticket-service | `SettleReservationIT` | The settlement reserve and its release move Redis and MySQL together, and a repeated release gives the stock back once. An auction gets one ticket however often and however simultaneously it asks, also when that was the last one; it gets it although Redis has lost count of the ticket or does not answer; a refused auction can ask again; a reservation that was released or belongs to another winner is not handed out |
| ticket-service | `StockReleaseTimeoutIT` | The 30-min timeout over a real delayed exchange; poison and failing messages dead-letter instead of looping forever |
| ticket-service | `OutboxIT` | Event row commits with the reserve, rolls back with it, and survives an unreachable broker |
| ticket-service | `OutboxRelayScheduleIT` | The relay runs on its real schedule: a reservation's event reaches Kafka with nobody calling the relay |
| auction-service | `AuctionCloseIT` | The whole service with the scheduler on its real schedule: bids MySQL has not seen yet decide the winner; a later, higher bid beats the last persisted one; bidders racing the close, the last 201 wins; an interrupted close is finished with the same winner; nobody bid expires; lost Redis state falls back to the bid table, and a bid on record beats a Redis that was rebuilt too low; a bid the columns cannot hold is refused and the lot still closes; a failed settlement does not reopen bidding |
| auction-service | `SettlementRecoveryIT` | The whole service with its schedulers, and lots that end while something is wrong: order-service down, answering 500 or dropping the connection; ticket-service down, hanging or out of tickets; a service that died half way. The ticket is kept, the order is made once the trouble is over, nobody is told before that, other lots close on time, also while Kafka is away, and the price does not change. No ticket for good ends as `SETTLEMENT_FAILED`, and the statement above puts the lot back |
| auction-service | `BidOutboxIT` | Accept and record are atomic; a bid orphaned by a crashed relay is reclaimed and published |
| order-service | `AuctionOrderIT` | An auction gets one order however often and however simultaneously it is asked for; a retry sets the timeout an earlier request failed to set; an order for another winner or price is not passed off; ticket orders with the same reference number are not in the way; on a table that was never given the unique key no order is made |
| event-store-service | `EventStorePipelineIT` | Kafka → Mongo end to end, and a poisoned event reaches the DLT |
| event-store-service | `ProjectionIdempotencyIT` | Redelivery leaves one row, does not inflate `bidCount`, does not regress a SETTLED auction |
| gateway-service | `GatewayRateLimitIT` | Per-user token bucket with real Redis and real JWTs; the two paths that used to go around it (`/{service-id}/**`, an empty path segment) reach nothing; a listed route whose service is down is 503 |
| gateway-service | `GatewayAllowListIT` | The route table is exactly the allow-list; every listed endpoint reaches its own service and needs a token unless marked public; unlisted, internal and non-canonical requests are refused and never forwarded; bad tokens are 401; identity headers come only from the token |
| notification-service | `NotificationPipelineIT` | A Kafka event becomes a stored notification through the real listeners and is not dead-lettered; one whose handling keeps failing is dead-lettered after its retries and logged |
| notification-service | `StompPushAuthIT` | No session opens without a valid token, by either verb, and none opens again once it has ended; a message from a client is refused and reaches nobody, over WebSocket or HTTP, signed in or not; a subscription names one destination, and only under `/topic/`; a real event still reaches a signed-in watcher; ticket pushes carry no buyer and no reservation; the browser client's other frames do not end its session |

```bash
mvn verify          # unit + integration (needs Docker)
mvn verify -DskipITs
```

### End-to-End Smoke Test

`node scripts/golden-path.mjs` drives a running stack through the gateway: 21 steps over
registration, a ticket purchase and a full auction, each checked from the outside (HTTP answers,
stock counters, orders, notifications, WebSocket pushes). It is not part of `mvn verify` and
not in CI, since it needs all nine services up. See
[Check the Golden Path and Load Demo Data](#check-the-golden-path-and-load-demo-data).

### Load Tests (k6)

Both hot write paths are benchmarked end-to-end with k6 — **zero oversell under 200 concurrent VUs** on ticket reserve (plus an optimistic-vs-pessimistic comparison), and **thousands of bids/s with zero lost bids** on the auction-bid path. Headline numbers are in [Performance & Load Testing](#performance--load-testing); full report in [loadtest/REPORT.md](loadtest/REPORT.md) — including why the bid throughput is quoted as a range and how a suspected 30% regression turned out to be measurement noise.

```bash
# oversell proof: 2,000 concurrent reserve attempts on 100 stock
k6 run -e STOCK=100 -e ITERATIONS=2000 -e VUS=200 loadtest/ticket-rush.js
# auction-bid throughput + no-lost-bids invariant (see loadtest/REPORT.md for the service flags)
k6 run --local-ips=127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5 -e ITERATIONS=20000 -e VUS=200 loadtest/auction-bid.js
```

## Current Status

| Phase | Description | Status |
|-------|-------------|--------|
| P0 | Project skeleton, Docker Compose, MySQL init, service discovery, Gateway | Done |
| P1 | User service (registration, JWT auth) | Done |
| P2 | Auction service (CRUD, atomic bidding, lifecycle scheduler) | Done |
| P3 | Ticket service (Lua stock deduction, reserve/confirm/cancel) | Done |
| P4 | Order service (state machine, payment, settlement saga) | Done |
| P5 | Event log (MongoDB append-only, CQRS projections, replay) | Done |
| P6 | Frontend (React SPA, WebSocket notifications) | Done |
| P7 | Observability (distributed tracing, structured logging, rate limiting) | Micrometer+Brave+Zipkin tracing, structured JSON logging to ELK, and gateway per-user rate limiting (Spring Cloud Gateway RequestRateLimiter + Redis token bucket) done; Kibana dashboards pending |
| P8 | Testing (unit, integration, K6 load tests) | Done — 267 unit tests + 285 Testcontainers integration tests (`mvn verify`) + an end-to-end smoke script (`scripts/golden-path.mjs`) + k6 load tests (zero oversell, optimistic-vs-pessimistic, gateway rate limiting, auction-bid throughput with no-lost-bids invariant) |
| P9 | README, architecture decision records, demo guide | This README + [10 ADRs](docs/adr/); rendered diagrams and demo guide pending |
| P10 | Event durability (transactional outbox) | Bid path done (Redis Stream, [ADR-0005](docs/adr/0005-redis-stream-outbox-for-bid-durability.md)); ticket path done (MySQL table, [ADR-0007](docs/adr/0007-transactional-outbox-for-mysql-backed-paths.md)); **order and auction lifecycle events still publish after their MySQL write and keep the dual-write gap** |
| P11 | Cloud deployment (AWS, Terraform) | Not started |

## Default Credentials

All credentials below are demo defaults for local development only:

| Service | Username | Password |
|---------|----------|----------|
| MySQL | root | root |
| MongoDB | root | root |
| RabbitMQ | guest | guest |
| The application, admin role (created by `deploy/mysql/init/01-user-db.sql`) | admin | admin123 |
| The application, demo bidders (created by `scripts/seed-demo.mjs`) | alice, ben, chloe | demo-pass-2026 |
