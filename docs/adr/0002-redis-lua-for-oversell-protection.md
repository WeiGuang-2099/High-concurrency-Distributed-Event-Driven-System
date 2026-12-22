# 2. Guard limited stock with a Redis Lua script, not a database lock

Date: 2026-06-25 (recorded retrospectively 2026-07-15)
Status: Accepted

## Context

Two paths must never oversell: reserving a ticket from limited stock, and accepting a bid only
if it beats the current highest. Both are read-then-write on a single hot row that thousands of
users hit at once — the classic lost-update race.

The conventional answer is to make the database serialize it: `SELECT ... FOR UPDATE`, or an
optimistic `UPDATE ... WHERE version = ?` with a retry loop. That is correct and simple, and it
puts every concurrent buyer in a queue behind one row lock for the duration of a transaction.

## Decision

Do the compare-and-set in Redis, in a Lua script (`reserve_ticket.lua`, `place_bid.lua`).

Redis runs a script atomically against its single-threaded core, so the check and the decrement
cannot interleave — the same guarantee a row lock gives, without a transaction spanning a network
round trip. MySQL remains the system of record; the Lua script is the admission controller in
front of it.

## Consequences

**Measured** (`loadtest/REPORT.md`, k6, same hardware):

- Zero oversell under 200 concurrent VUs: 2,000 simultaneous reserve attempts on 100 stock sold
  exactly 100. Redis and MySQL agree afterwards.
- ~1.5x the throughput of the pessimistic-lock implementation at lower tail latency (Scenario 3,
  head-to-head against `SELECT ... FOR UPDATE` on the same data).
- The bid path, which answers from Redis alone, sustains multiples of the reserve success path —
  the reserve path still does its MySQL write on the request thread, which is what bounds it.

**The cost, stated plainly:** correctness now depends on Redis and MySQL agreeing, and they are
two systems. That obligation is real and shows up in three places in this repo:

- `AuctionStateWarmer` rebuilds Redis bidding state from MySQL on startup, because Redis is not
  the durable record and a restart with an empty Redis would silently accept bids below the true
  highest.
- The bid path needed ADR-0005 to make an accepted bid durable at all.
- Every load test asserts convergence (Redis == MySQL == max persisted row) rather than assuming
  it, because "they agree" is the assumption most likely to be quietly false.

A row lock would have needed none of that. This is a throughput-for-complexity trade, and it is
only worth it because these two paths are the contended ones. Everything else in the system uses
ordinary transactions.

## Correction, 2026-12-20: the record had no veto, and stock had a second door

The decision above says that MySQL remains the system of record and the Lua script is the
admission controller in front of it. As first shipped, two things made that less true than it
reads.

**The MySQL write did not check anything.** After Redis admitted a reserve, the service ran
`UPDATE ticket_stock SET reserved_quantity = reserved_quantity + ?` with no condition. The
system of record recorded whatever Redis had decided. Had Redis ever been wrong (a counter
rebuilt from stale data, writes lost in a crash, a key edited by hand), the row would have gone
past its total and nothing would have objected.

**Settlement took stock without telling Redis.** The auction settlement reserved the winner's
ticket in MySQL only. A ticket type can be an auction lot and on general sale at once, so Redis
went on offering a ticket that was already gone, and the unconditional `UPDATE` then sold it a
second time. This needed no concurrency at all: one settlement followed by one purchase on a
ticket type with a stock of one. The load tests could not have found it, because they only ever
drove one path.

What changed:

- There is one statement that takes stock, `incrementReservedIfAvailable`, and it only matches
  while `total - reserved - sold` covers the request. The unconditional variant is deleted. A
  miss after Redis said yes is logged as a disagreement between the two stores and the request
  is refused.
- Every path that takes stock runs both steps: the Lua script, then the guarded `UPDATE`. The
  settlement reserve and its release now move the Redis counter as well. (Since
  [ADR-0010](0010-settlement-goes-forward.md) the settlement does the two in the other order: a
  winner must not lose a ticket because the count in Redis is too low.)
- `ticket_stock` carries two `CHECK` constraints (no negative quantity, and
  `reserved + sold <= total`). The service does not rely on them. They are there for a code path
  that does not exist yet and for statements typed into a console.
- The exception is deliberate: the pessimistic-lock endpoint used only for the benchmark in
  Scenario 3 still leaves Redis out, because measuring a path without Redis is its purpose. It
  uses the same guarded statement, so it cannot oversell; what it can do is leave Redis
  over-reporting, which costs later requests a wasted round trip to MySQL.

The rule this leaves behind: Redis may be wrong in either direction and the worst outcome is a
refused request or an unsold ticket, never an oversold one. What is still missing is anything
that notices drift while the service runs. The counters are rebuilt from MySQL only at startup.

Tests: `StockArbiterIT` (the two-door case, Redis over-reporting, the constraints, a mixed
concurrent run) and `SettleReservationIT`. Each fix was reverted on its own to check that a test
failed without it.
