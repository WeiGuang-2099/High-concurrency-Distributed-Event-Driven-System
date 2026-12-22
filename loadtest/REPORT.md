# Load Test Report

Tool: [k6](https://k6.io) v2.0.0. Scenarios 1-3 benchmark the ticket reserve (flash-sale) path
against `ticket-service` directly on `:8082`; Scenario 4 proves the gateway per-user rate
limiter (through the gateway, by design); Scenarios 5, 6 and 8 drive the auction-bid path against
`auction-service` directly on `:8081`, and 8 ends the auction while the bids are coming in;
Scenario 9 ends fifty auctions at once while the services behind them are in trouble (a Node
script, not k6). Service benchmarks inject the `X-User-*` headers the
gateway normally adds — hitting the service directly isolates it under test (no gateway, JWT,
or other JVMs competing for CPU), the correct setup for a benchmark.

## Environment

- Single Windows laptop, 15.7 GB RAM. ticket-service runs **in isolation** + infra in Docker.
  (The full 7-service mesh needs ~16 GB+ to stay stable; see note at the bottom.)
- ticket-service: Java 21, Spring Boot 3.2.5, Tomcat, HikariCP (default pool).
- Infra (Docker): MySQL 8, Redis 7, Kafka (KRaft), RabbitMQ.
- Reserve path under test: **Redis Lua** atomic check+decrement → **MySQL** (insert reservation +
  `UPDATE ... reserved_quantity+1` on the stock row) → afterCommit: Kafka event + RabbitMQ delayed message.
  Since 2026-12-20 that `UPDATE` only matches while the row still has the units (Scenario 7).

### Launching ticket-service for the benchmark

Start the service in isolation with these JVM/Spring overrides (required on Windows — see
"Required flags" below):

```bash
java -jar ticket-service/target/ticket-service-1.0.0-SNAPSHOT.jar \
  --server.tomcat.accept-count=1000 \
  --server.tomcat.max-connections=4096 \
  --server.tomcat.threads.max=300
```

**Required flags (why):**

- `--server.tomcat.accept-count=1000` — **the one that actually matters.** Tomcat's default
  accept-count (the OS listen backlog) is **100**, which is smaller than the 200-VU connection
  burst. k6 opens all VU connections near-simultaneously; the backlog overflows and Windows
  RSTs the excess, which k6 reports as `connectex: ... actively refused`. With `shared-iterations`,
  each refused connection fails its iteration and the VU immediately retries, so a small initial
  overflow cascades into a near-total failure. Single-/low-VU runs are unaffected. Raising the
  backlog past the VU count eliminates the refusals entirely.

## Scenario 1 — Oversell correctness under contention

`STOCK=100, ITERATIONS=2000, VUS=200`

| metric | value |
|---|---|
| reserve_success | **100** |
| reserve_out_of_stock | 1900 |
| reserve_errors (5xx) | **0** |
| final stock | reserved=100, sold=0, available=0 |
| **oversell check** | **PASS** — reserved+sold (100) ≤ total (100) |
| latency | p95 = 632 ms, p99 = 683 ms |
| throughput | ~921 req/s |

**Exactly 100 reservations out of 2000 concurrent attempts.** Redis decrement count == MySQL
reserved count. Zero oversell under 200 concurrent buyers.

## Scenario 2 — Successful-reserve throughput (full row contention)

`STOCK=10000, ITERATIONS=10000, VUS=200` (every request decrements the same stock row)

| metric | value |
|---|---|
| reserve_success | **10000 / 10000** |
| reserve_errors (5xx) | **0** |
| http_req_failed | **0.00%** (0 / 10002) |
| throughput | ~261 req/s (sustained, all-success path) |
| latency | p95 = 903 ms, p99 = 1.17 s |
| final stock | reserved=10000, available=0 |
| **oversell check** | **PASS** — reserved+sold (10000) ≤ total (10000) |

**All 10000 reserves succeeded with zero socket-level failures.** (An earlier run on the default Tomcat
backlog lost 563 requests to connection refusals — that was the `accept-count` issue documented above,
not a server fault; raising the backlog eliminated it.) p95 = 903 ms exceeds the 800 ms threshold here:
that threshold is calibrated for the oversell scenario, where ~95% of requests are fast out-of-stock
rejections; on this all-success path every request runs the full MySQL insert + hot-row `UPDATE` +
synchronous RabbitMQ send, so higher latency is expected. Correctness (zero oversell, zero errors,
10000/10000 reserved) is unaffected.

## Key findings

- **Headline: zero oversell**, verified by a post-run invariant (`reserved + sold ≤ total`) under 200
  concurrent VUs, in both small- and large-stock runs.
- **Redis-Lua ↔ MySQL stay consistent** — Redis net decrements always equal MySQL `reserved_quantity`,
  even at saturation.
- The throughput ceiling on this hardware is gated by the **MySQL success path** (row insert + hot-row
  `UPDATE` + synchronous RabbitMQ send in `afterCommit`), not by the Redis check. This is the natural
  next optimization target.
- **Optimistic (Redis-Lua) beats pessimistic (`SELECT ... FOR UPDATE`) by ~1.5x throughput** at equal
  correctness (Scenario 3): moving the contention check into Redis shortens how long each request holds
  the MySQL row lock.
- **Removing MySQL from the request path entirely is worth ~13.6x** (Scenario 5): the auction-bid
  path answers from a Redis Lua compare-and-set and persists asynchronously via Kafka, sustaining
  ~3,560 bids/s against reserve's ~261 req/s — with a post-run invariant proving zero accepted
  bids were lost on the way to MySQL.

## Scenario 3 — Optimistic (Redis-Lua) vs Pessimistic-lock head-to-head

`STOCK=8000, ITERATIONS=8000, VUS=50` for both, all-success path. `POST /api/tickets/reserve` (Redis-Lua
atomic check + local `@Transactional`) vs `POST /api/tickets/reserve-pessimistic` (`SELECT ... FOR UPDATE`
on the stock row, no Redis).

| metric | Redis-Lua (optimistic) | `SELECT ... FOR UPDATE` (pessimistic) |
|---|---|---|
| reserve_success | 8000 / 8000 | 8000 / 8000 |
| reserve_errors (5xx) | 0 | 0 |
| **throughput** | **~282 req/s** | **~185 req/s** |
| latency p95 | 218 ms | 332 ms |
| latency p99 | 243 ms | 385 ms |
| latency avg / max | 176 ms / 268 ms | 269 ms / 598 ms |
| **oversell check** | **PASS** | **PASS** |

**Both prevent oversell; Redis-Lua delivers ~1.5x the throughput at lower latency.** The pessimistic
variant serializes every reserve on the row lock for the *whole* transaction (lock held across the insert
+ update + commit), so concurrent buyers queue behind the lock. Redis-Lua does the contention check
atomically in memory and only touches MySQL for the (still row-contended but shorter) write, so the lock
is held for less of each request — hence higher throughput and a tighter latency tail.

## Scenario 4 — Gateway per-user rate limiting (Redis token bucket)

Run 2026-07-06. Unlike Scenarios 1-3 (service benchmarked in isolation), this one goes **through
the gateway on :8080** — that is where the limiter lives. Stack: eureka-server, config-server,
gateway-service, user-service, ticket-service + Docker infra. The hot write routes
(`POST /api/tickets/reserve`, `POST /api/auctions/{id}/bids`) carry Spring Cloud Gateway's
`RequestRateLimiter` with the Redis token-bucket implementation, keyed by the JWT-derived
`X-User-Id` header. Reserve budget: **replenish 5 tokens/s, burst 10, per user**.

Two concurrent scenarios, all with real JWTs (users registered + logged in through the gateway
during setup):

| scenario | load | passed limiter | throttled (429) |
|---|---|---|---|
| hammer — 1 user | 30 req/s x 20 s = 601 requests | **106** | **495** |
| compliant — 5 users | 2 req/s each x 20 s = 200 requests | 200 | **0** |

- **The bucket math holds.** One user firing 30 req/s got 106 requests through — the theoretical
  budget is burst 10 + replenish 5/s x 20 s = **110**. The other 495 were rejected at the gateway
  with `429` + `X-RateLimit-*` headers and **never reached ticket-service**.
- **Per-user isolation.** Five compliant users sharing the same 20-second window saw **zero** 429s:
  one scripted abuser cannot starve legitimate buyers, because every user has an independent bucket
  (keyed by the `X-User-Id` the gateway derives from the verified JWT — clients cannot spoof it).
- Zero unexpected statuses (`rl_errors = 0`).

The same behavior is pinned down in `GatewayRateLimitIT` (gateway module, runs in `mvn verify`
against a real Redis container): burst-then-429 per user, throttled requests never reaching the
backend, per-user isolation, an independent bucket on the bid route, and non-hot routes bypassing
the limiter entirely.

*Correction, 2026-11-12:* when this scenario was run there were two ways around the limiter, and
neither the k6 script nor the integration test of the time could see them. The discovery locator
published `/ticket-service/api/tickets/reserve` on a route with no limiter, and an empty path
segment (`/api/tickets//reserve`) missed the limited route while still reaching the service. Both
are closed and both are now cases in `GatewayRateLimitIT`; see
[ADR-0008](../docs/adr/0008-gateway-allow-list-and-canonical-paths.md).

## Scenario 5 — Auction bid throughput (pure-Redis hot path)

Run 2026-07-06. `VUS=200, ITERATIONS=20000`, every bid against **one** auction, hitting
auction-service directly on `:8081` (gateway deliberately bypassed — the per-user bid limiter
is proven separately in Scenario 4). The bid hot path never touches MySQL: a Lua script on the
`auction:{id}:highest` hash atomically rejects any bid not strictly above the current highest,
and accepted bids are persisted **off the request path** (Kafka `BidPlacedEvent` → bid-persistor
consumer → MySQL `bid` row + compare-and-set snapshot update, deduplicated by event id).

Each k6 iteration bids a unique, globally increasing amount (start price + 0.01 x iteration
number), so out-of-order arrivals lose the compare-and-set race exactly like real concurrent
bidders sniping one item.

| metric | value |
|---|---|
| **throughput** | **~3,560 bids/s** sustained (20,000 bids in 5.6 s) |
| latency | med = 57 ms, p95 = 71 ms, max = 87 ms (at 200-VU saturation) |
| bid_accepted (201, new highest) | 1,064 |
| bid_too_low (400, lost the CAS race) | 18,936 |
| bid_errors (5xx / unexpected) | **0** |
| **lost bids** (Redis 201s vs MySQL rows) | **0** — 1,064 accepted == 1,064 persisted |
| final highest: Redis hash / MySQL snapshot / max bid row | **300.00 == 300.00 == 300.00** |
| Kafka consumer drain time after the burst | ~14 s |

- **~13.6x the reserve success path** (~3,560 vs ~261 req/s, Scenario 2, same hardware). The
  two paths bracket a design tradeoff: a reserve success runs its MySQL insert + hot-row
  `UPDATE` synchronously on the request thread (strong synchronous consistency); a bid answers
  from Redis alone and defers durability to Kafka. The post-run invariants are what make that
  deferral defensible.
- **Invariants verified after the run** (in `teardown()` + `handleSummary()`):
  - *Monotonic highest*: the Lua script accepts only strictly-higher amounts, so all 1,064
    persisted amounts are unique and the max equals the final highest — verified across every
    persisted row.
  - *No lost bids*: k6-counted 201 responses == MySQL `bid` rows (the async pipeline dropped
    nothing; producer runs with `acks=all` + idempotence). **This run observed no loss; it did
    not prove loss was impossible** — the code returned 201 and then published fire-and-forget,
    so a broker hiccup would have lost the bid silently. Scenario 6 closes that with an outbox.
  - *Convergence*: Redis highest hash == MySQL auction snapshot == max persisted bid row. The
    Redis value is read through the public API by a probe bid at 0.01, whose `BID_TOO_LOW`
    message echoes the current Redis highest.
- med latency 57 ms at 200 VUs is queueing, not work: 200 concurrent / 3,560 req/s = 56 ms
  (Little's law). Accepted bids complete in ~2 ms of server time.
- **Client-side finding** (same family as the `accept-count` note above): Tomcat hard-closes
  keep-alive connections on 4xx responses (`Http11Processor.statusDropsConnection`), so this
  rejection-heavy workload costs the load generator a fresh connection per 400 — ~19k dials in
  a few seconds exhausted Windows' 16,384 dynamic ports (diagnosed via 9k+ `TIME_WAIT` sockets
  and a curl probe showing `Connection: close` on the 400s). Fix: spread VUs across loopback
  source IPs with `--local-ips` (one port space each); the script fails a threshold if any dial
  error slips through regardless.

## Scenario 6 — Bid outbox: does making the bid durable cost throughput?

Run 2026-07-15, after the bid path moved to a Redis Stream outbox (`place_bid.lua` now appends
every accepted bid to `auction:bid:outbox` inside the same script that accepts it; `BidOutboxRelay`
drains the stream to Kafka and acknowledges only once the broker has the event). Scenario 5's
"no lost bids" held in a run where nothing went wrong — it was not a guarantee, because the old
code returned 201 and then published fire-and-forget.

**The measurement question:** Scenario 5 recorded ~3,560 bids/s. Today the outbox build measured
~2,400-2,700. That looked like a 30% regression, but attributing it to the change would have been
wrong — only ~4% of requests (the accepted ones) even reach the `XADD`. So the old code was
re-measured **in the same session, on the same machine state**, by stashing the outbox work:

| build | runs | bids/s |
|---|---|---|
| baseline (no outbox, `1684a15`) | 2 | 2,512 / 3,004 |
| outbox | 3 | 2,425 / 2,657 / 2,675 |

The two ranges overlap: **the outbox's cost is below this machine's run-to-run noise** (the
baseline alone spans ±20%). The ~3,560 figure in Scenario 5 is not reproducible today at all,
including on the code that produced it — it reflects a cleaner machine (fewer containers, less
memory pressure), not a faster design. Compare rows within a session, never across.

Invariants on every outbox run: **0 lost bids** (790 accepted == 790 persisted), convergence
`300.00 == 300.00 == 300.00`, all persisted amounts unique. Relay drained fully every time
(`XINFO GROUPS`: `pending 0`, `lag 0`).

**Two bugs this benchmark caught that the integration tests did not:**

1. **The relay was dead for an entire run** — 887 bids accepted, **0 persisted**. The listener's
   blocking `XREADGROUP` polls for 1 s, but the shared Lettuce factory runs a deliberately tight
   `timeout: 200ms` (the bid hot path wants to fail fast on a slow Redis). Every poll timed out,
   and Spring's `StreamPollTask` cancels the subscription on *any* error by default — so one
   timeout 0.2 s after startup killed the relay permanently, leaving one log line. The ITs missed
   it because they drive the relay directly and never exercise the listener container. Fixed with
   a dedicated connection factory for the relay (command timeout > poll timeout) and
   `cancelOnError(t -> false)`.
2. **`cancelOnError(t -> false)` then proved itself under real failure.** Back-to-back runs
   exhausted Windows' dynamic ports again (12,774 `TIME_WAIT`), which also starved the relay's
   Redis connections: `Unable to connect to Redis`, logged repeatedly. The relay kept polling,
   recovered when ports freed, and drained to `lag 0` — where the old default would have died on
   the first error.

## Scenario 7 — Two doors to one stock: a buyer and an auction settlement

Run 2026-12-20 (k6 v2.4.0), after every path that takes stock was moved behind one arbiter
(ADR-0002, correction of 2026-12-20).

Scenarios 1-3 only ever drove the public reserve. Stock has a second door: when an auction
closes, auction-service calls `POST /api/tickets/internal/settle-reserve` to hold the winner's
ticket, and a ticket type can be an auction lot and on general sale at once. `ticket-rush.js`
gained `SETTLE_RATIO`, which sends that share of the attempts to the settlement endpoint, on the
same ticket type as the buyers.

`STOCK=100, ITERATIONS=2000, VUS=200, SETTLE_RATIO=0.5`, both builds in the same session:

| | before (`eaa9426`) | after |
|---|---|---|
| public reserves accepted | 100 | 63 |
| settlement reserves accepted | 49 | 37 |
| final stock row | reserved = **149** of 100 | reserved = **100** of 100 |
| **oversell check** | **FAIL** | **PASS** |
| reserve_errors (5xx) | 0 | 0 |

**The old build oversold by 49 and reported nothing.** No 5xx, no log line: all 149 callers got
a 200 and a reservation. Redis admitted exactly 100 buyers, as it was built to. The settlement
reserve checked MySQL alone, and 49 of them got in while the row still looked free. The buyers'
`UPDATE` had no condition, so it carried the row from there to 149. The 49 is timing, not a
bound: had the settlements all arrived first, the same run would have ended at 200.

After the fix both doors pass the same Lua script and the same guarded `UPDATE`. (Since ADR-0010 the
settlement asks MySQL alone and tells Redis afterwards. Scenario 9 repeats this run.) Afterwards the
Redis counter was 0, the row had 0 available, and there were exactly 100 `PENDING` reservations.
Scenario 1 was re-run on the new build as well: exactly 100 of 2,000, Redis and MySQL agreeing.

**Did the guard cost anything?** The guarded `UPDATE` and two `CHECK` constraints sit on the hot
row, so the old and new builds were measured in the same session, alternating (old, new, old,
new), each on a fresh start followed by a 2,000-reserve warm-up. "Before" is the old jar on a
table without the constraints; "after" is the new jar with them.

| build | runs | 8,000 reserves at 50 VUs, req/s | p95 |
|---|---|---|---|
| before (`eaa9426`) | 2 | 104.6 / 101.5 | 577 / 608 ms |
| after | 2 | 103.6 / 105.6 | 575 / 579 ms |

The ranges overlap: **the cost is below what this machine can measure.** The 4-second oversell
burst (Scenario 1's parameters) gave p95 of 932 / 969 ms before and 1.01 s / 1.21 s / 992 ms
after. That is a handful of short runs, and the request path for the 95% that Redis turns away
did not change, so no conclusion is drawn from it beyond "no error, exactly 100, every time".

Both builds were far slower today than in Scenarios 1-3 (about 100 req/s at 50 VUs against 282),
and both crossed the script's latency thresholds on the oversell burst. The machine had about
2 GB of RAM free and the service ran with a 768 MB heap cap; which of the two accounts for the
gap was not investigated. Compare rows within a session, never across.

## Scenario 8 — Closing an auction in the middle of a rush

Run 2026-12-20 (k6 v2.4.0), for the change that reads the winner from Redis in the step that
closes the auction ([ADR-0009](../docs/adr/0009-winner-from-the-closing-snapshot.md)).

Scenarios 5 and 6 prove that an accepted bid is not lost, on an auction that stays open for two
hours. They cannot say who wins, because their auction never ends. `auction-close.js` creates an
auction that lives about 12 seconds, lets 100 bidders raise on it until the service turns them
away, and then compares the recorded winner with the bids the clients were answered 201 for.
Amounts are `start + 0.01 x attempt number` and every attempt has its own bidder id, so a winner
id names one bid exactly.

auction-service ran in isolation as in Scenario 5, with `loadtest/settlement-stub.mjs` standing
in for ticket-service and order-service so that settling the lot had something to call. Both
builds in one session, two runs each, each leg on a fresh start:

| | before (`c44bff1`), run 1 | before, run 2 | after, run 1 | after, run 2 |
|---|---|---|---|---|
| bids answered 201 before the close | 1,087 | 1,901 | 1,722 | 2,383 |
| highest amount answered 201 | 146.84 | 176.79 | 210.65 | 258.87 |
| **the lot went for** | **125.14** | **130.86** | **210.65** | **258.87** |
| **highest accepted bid wins** | **FAIL** | **FAIL** | **PASS** | **PASS** |
| bids refused once closed | 2,096 | 2,285 | 2,334 | 2,403 |
| accepted after a bidder had been refused | 0 | 0 | 0 | 0 |
| accepted (201) vs rows in MySQL afterwards | 1,087 / 1,087 | 1,901 / 1,901 | 1,722 / 1,722 | 2,383 / 2,383 |

**The old build sold the lot to a bid that had been overtaken thousands of attempts earlier,
and reported nothing.** In run 1 the winning bid was attempt 2,514 and the last accepted one
was attempt 4,684. The stub was asked to create an order for 125.14. No error, no log line, and
no bid was lost: every one of the 1,087 accepted bids reached the `bid` table within the next
half minute. They were simply not there yet when the close asked. Redis was accepting 100 to
200 bids a second and the consumer that writes the rows was not keeping up: the highest row it
had written by the close came from about half way through the rush in run 1, and from attempt
3,086 of 7,679 in run 2. The old close read the highest row it could see.

After the fix the close script returns the highest bid Redis holds in the same step that stops
bidding, and the winner's bid was the highest amount any client had been told 201 for, both
times. The later rows then agree with it.

**How the check is made.** The run fails (non-zero exit) on a comparison in `teardown()` between
the winner and the highest bid row once the rows have drained. A second comparison is printed
after the k6 summary, between the winner and the highest amount this client was answered 201
for. That one needs nothing from MySQL and is the stronger of the two, but k6 does not let
`handleSummary()` fail a run, so it has to be read. Both said the same thing in all four runs.

**Did anything on the bid path get slower?** The request path is unchanged apart from a
validation annotation on the amount (it must fit `DECIMAL(10, 2)`). Scenario 5's parameters
(`VUS=200, ITERATIONS=20000`), alternating builds (old, new, old, new), each on a fresh start:

| build | runs | bids/s | p95 |
|---|---|---|---|
| before (`c44bff1`) | 2 | 889 / 1,077 | 373 / 298 ms |
| after | 2 | 1,015 / 1,164 | 332 / 261 ms |

The ranges overlap and each build got faster from its first run to its second, which is the
machine and not the code. Two more runs, taken straight after each build's close runs on the
same start, gave 701 (before) and 1,853 (after). They are not like for like and show how wide
this machine's spread is on the day. All six bid runs passed the no-lost-bids and convergence
checks.

**One finding outside the change.** In the first leg 15 bid requests were answered 500: the
Redis client's 200 ms command timeout fired (13 inside one second, 2 in the next run). No other
leg had any. A bid that times out this way may still have been applied by Redis, so it can
count, and even win, without its bidder ever seeing 201. It did not decide either result above,
but it is a real property of the bid path and is listed in the README's known gaps.

As in Scenario 7, every number here is far below Scenarios 5 and 6 (about 1,000 bids/s against
2,400 to 3,560). The service ran with a 768 MB heap cap and the machine had between 1.6 and
3.5 GB of RAM free. Compare rows within a session, never across.

## Scenario 9 — Fifty auctions end while the services behind them are in trouble

Run 2026-12-22 (the reruns at the end with k6 v2.4.0), for the change that repeats a settlement
until the winner's order exists ([ADR-0010](../docs/adr/0010-settlement-goes-forward.md)).

Scenario 8 ends one auction with two healthy services behind it. This one asks what the winners get
when they are not healthy. `settlement-outage.mjs` (plain Node, no k6) opens 50 auctions with one
bid on each, lets them all end in the same second, and plays ticket-service and order-service
itself, so that the trouble begins and ends on a clock. Like the real ones it makes one reservation
and one order per auction, however often it is asked. Both builds in one session, alternating, one
run each, each on a fresh start. Times are seconds after the end of the auctions.

| trouble | | before (`fc3c320`) | after |
|---|---|---|---|
| none | last auction closed | 2.2 | 0.8 |
| | winners with an order | 50 of 50, last at 2.2 | 50 of 50, last at 3.2 |
| order-service answers 503 for the first 20 s | winners with an order | **0 of 50** | **50 of 50**, last at 37.0 |
| | auctions that say `SETTLED` without an order | **50** | 0 |
| | tickets given back | 50 | 0 |
| both services take 1 s to answer | last auction closed | **101.5** | **0.7** |
| | winners with an order | 50 of 50, last at 101.5 | 50 of 50, last at 104.5 |
| order-service makes the order, and its answer is lost | tickets given back although the order exists | **50** | 0 |
| | winners with an order | 50 of 50 | 50 of 50, last at 5.5 |

**An outage of 20 seconds cost every winner their order, for good.** The old build set the auction
to `SETTLED`, called, failed, gave the ticket back and logged an error. Nothing ever looked at it
again. The new one made about five attempts for each auction (252 calls to each service) and was
done 17 seconds after the outage. The last ones take that long because the wait between attempts
has grown to 16 seconds by then.

**A slow service kept auctions open.** Until it is closed an auction takes bids, and the old build
closed one, settled it, and then closed the next. With one second per answer the last of the 50
took bids for 101.5 seconds after its end. One second is a mild case: the old client would have
waited a minute. The settlements themselves are not faster now, there is still one after the other.
They have stopped being in the way.

**A lost answer gave away tickets that had been sold.** The old build took a broken connection for
"no order" and released the ticket. All 50 winners had an order they could pay, and all 50 tickets
were back on sale.

### The same on the real services

A stub can be wrong about what it stands in for. So auction-service, ticket-service and
order-service were run together, with one ticket per auction, and put in trouble one way at a time:

| what was done | what became of the auction |
|---|---|
| order-service stopped before the end and started again 31 s later | `SETTLED` at the 7th attempt, 51 s after it was up again: one reservation, one order |
| auction-service killed while order-service was working on its request | order-service made the order with nobody listening. auction-service came back, waited for the dead claim to run out, asked again and got that order: `SETTLED`, 18 s after the start, one reservation, one order |
| a buyer held the last ticket, and let it go after the second refusal | `SETTLED` 2.1 s later |
| Kafka stopped before auction-service was started | see below |

The last one found something that no test had. Opening or closing an auction sends an event, and a
producer that has not reached Kafka yet waits a minute for it before it gives up. Four auctions
that open together and end together 8 seconds later:

| seconds after its end that an auction was closed | before (`fc3c320`) | after |
|---|---|---|
| first | 80.8 | 2.9 |
| second | 200.9 | 3.1 |
| third | 321.2 | 13.0 |
| fourth | still open after 380 | 22.3 |

The wait is limited to 5 seconds now. The event is lost in both cases, because these events have no
outbox.

### Did anything get slower?

Buying a ticket writes to the reservation table, which has a unique key more than before. Scenario
7's parameters, alternating builds, each on a fresh start after a warm-up of 2,000:

| build | runs | 8,000 reserves at 50 VUs, req/s | p95 |
|---|---|---|---|
| before (`fc3c320`) | 2 | 234.4 / 238.9 | 238 / 237 ms |
| after | 2 | 233.3 / 244.4 | 240 / 221 ms |

No difference that this machine can measure. (Both builds were about twice as fast as in Scenario 7,
which is the machine on the day. Compare rows within a session, never across.)

Since this change a settlement no longer asks Redis whether there is a ticket: MySQL decides, and
Redis is told after the commit. So Scenario 7's mixed run was repeated: 100 tickets, 2,000
attempts, half of them settlements. 51 buyers and 49 settlements got one, exactly 100, and both
counters ended at 0. Scenario 1 gave exactly 100 as well.

Scenario 8 was repeated too, with 40 bidders for 6 seconds: the auction went for 263.52, the
highest amount any client had been answered 201 for, and all 2,934 accepted bids were in MySQL
afterwards. A first run with the usual 100 bidders for 12 seconds does not count. The machine was
fast enough that day to use up its 16,384 client ports within that time (see Scenario 5), after
which neither k6 nor the service could open a connection.

## Reproduce

First start infra (Docker) and launch ticket-service **with the required flags** from
"Launching ticket-service for the benchmark" above. Then (k6 v2.0.0; `winget install GrafanaLabs.k6`):

```bash
# oversell proof (Lua)
k6 run -e STOCK=100   -e ITERATIONS=2000  -e VUS=200 loadtest/ticket-rush.js
# successful-reserve throughput (Lua)
k6 run -e STOCK=10000 -e ITERATIONS=10000 -e VUS=200 loadtest/ticket-rush.js

# two doors to one stock (Scenario 7): half the attempts go through the settlement reserve
k6 run -e STOCK=100   -e ITERATIONS=2000  -e VUS=200 -e SETTLE_RATIO=0.5 loadtest/ticket-rush.js

# head-to-head comparison: optimistic Redis-Lua vs pessimistic SELECT ... FOR UPDATE
k6 run -e ENDPOINT=/api/tickets/reserve              -e STOCK=8000 -e ITERATIONS=8000 -e VUS=50 loadtest/ticket-rush.js
k6 run -e ENDPOINT=/api/tickets/reserve-pessimistic  -e STOCK=8000 -e ITERATIONS=8000 -e VUS=50 loadtest/ticket-rush.js

# gateway per-user rate limiting (Scenario 4) - needs eureka-server, config-server,
# gateway-service, user-service and ticket-service running (no special Tomcat flags):
k6 run loadtest/gateway-rate-limit.js

# auction bid throughput (Scenario 5) - start auction-service in isolation first:
#   java -jar auction-service/target/auction-service-1.0.0-SNAPSHOT.jar \
#     --server.tomcat.accept-count=1000 --server.tomcat.max-connections=4096 \
#     --server.tomcat.threads.max=300 --server.tomcat.max-keep-alive-requests=-1 \
#     --eureka.client.enabled=false --spring.cloud.config.enabled=false
# (--local-ips works around the Tomcat-closes-on-4xx port exhaustion, see Scenario 5)
k6 run --local-ips=127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5 -e ITERATIONS=20000 -e VUS=200 loadtest/auction-bid.js

# closing an auction mid-rush (Scenario 8) - auction-service as above, plus a stub for the two
# services the settlement calls and two flags that point the service at it:
#   node loadtest/settlement-stub.mjs 18090
#   java -jar auction-service/target/auction-service-1.0.0-SNAPSHOT.jar <the flags above> \
#     "--spring.cloud.discovery.client.simple.instances.ticket-service[0].uri=http://127.0.0.1:18090" \
#     "--spring.cloud.discovery.client.simple.instances.order-service[0].uri=http://127.0.0.1:18090"
k6 run --local-ips=127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5 -e VUS=100 -e LIFE_SECONDS=12 loadtest/auction-close.js

# fifty auctions ending while the services behind them are in trouble (Scenario 9) - auction-service
# as for Scenario 8, but without settlement-stub.mjs: the script plays the two services itself.
TROUBLE=down node loadtest/settlement-outage.mjs     # or TROUBLE=none, slow, lost
```

> The Scenario 1-3 runs above were re-verified on 2026-06-26 (k6 v2.0.0) — zero oversell, zero
> `reserve_errors` on every run. Note k6's `http_req_failed` is high on the oversell and bid runs
> only because it counts expected business rejections (out-of-stock / bid-too-low **400**s) as
> non-2xx; each script's own error counter (5xx / unexpected only) is the meaningful error metric.

> Note: Scenarios 1-3 measured the service in isolation. Running all 7 services + full infra on a
> 15.7 GB machine exhausts RAM (free ~1.4 GB), which destabilizes the gateway's discovery/Redis
> connections — so gateway-routed *throughput* benchmarks need a bigger host or fewer co-located
> services. Scenario 4 is gateway-routed but runs at a deliberately modest 40 req/s with only five
> JVMs up, which this machine handles fine.
