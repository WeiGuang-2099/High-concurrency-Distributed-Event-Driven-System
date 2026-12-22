# 9. The winner of an auction is read from Redis, in the step that closes it

Date: 2026-12-20
Status: Accepted

## Context

A bid is accepted in Redis. `place_bid.lua` compares it with the highest bid so far, stores it
and writes it to the outbox stream, and the bidder gets 201. The row in the MySQL `bid` table is
written afterwards: the relay moves the stream entry to Kafka and a consumer inserts it
([ADR-0005](0005-redis-stream-outbox-for-bid-durability.md)). That is what keeps MySQL off the
request path, and it means MySQL is always some distance behind what bidders have been told.

The scheduler closed an ended auction in two steps. It set the auction's status in Redis to
`CLOSED`, and then asked the `bid` table for the highest row. Whatever the table had not
received yet did not count. Three things followed, none of them needing a fault:

- A bid accepted shortly before the close lost to an earlier, lower one.
- If no row had arrived at all, the auction was declared `EXPIRED` with "no bids", after
  bidders had been answered 201.
- The rows did arrive later. The auction's bid history then showed a bid above the price the lot
  had gone for, placed before the close, by somebody who did not win.

`AuctionCloseIT` reproduces it on the whole service, with the scheduler on its real schedule.
Against the old code 5 of the 7 cases it then had failed. In the one that lets eight bidders
raise until they are turned away while the auction ends on its own clock, the lot went for
101.66 and the last bid to be answered 201 was 133.90. Under load the gap is wider
(`loadtest/auction-close.js`, 100 bidders, two runs): 125.14 against 146.84, and 130.86
against 176.79.

A second defect sat in the same lines. When settlement failed after the winner had been
written, the scheduler set Redis back to `ACTIVE`. The matching MySQL statement only moves
`PENDING` to `ACTIVE`, so the row stayed `SETTLED` with its winner, and Redis took bids again on
a lot that had already been decided. Each of those was answered 201 and could not win.

Alternatives considered:

1. **Wait for MySQL to catch up, then ask it.** This needs a definition of "caught up" that
   spans the stream, the relay, Kafka and the consumer, and it makes closing an auction depend
   on all four being healthy. With the broker down no auction could close.
2. **Write the bid row on the request path.** Then MySQL is never behind. It is also the thing
   the bid path was built to avoid: the load test measures the path that writes MySQL per
   request at a small fraction of the bid path's throughput (`loadtest/REPORT.md`, Scenarios 2
   and 5).
3. **Close in Redis, then read the highest bid from Redis, as two commands.** This is correct
   as long as the read comes after the close, because nothing changes the hash once the status
   is not `ACTIVE`. It is the same idea as the decision below. What it lacks is anything that
   keeps the two commands in that order: read first and close second is the old bug again, and
   it would look just as reasonable in a diff.

## Decision

1. **One script closes the auction and returns who was ahead.** `close_auction.lua` sets the
   status to `CLOSED` and returns the highest hash. `place_bid.lua` accepts a bid only while the
   status is `ACTIVE`, and Redis runs scripts one at a time, so every bid ran either before the
   close, and is in what the script returns, or after it, and was refused. There is no accepted
   bid the snapshot does not account for.
2. **The scheduler takes the winner from that snapshot. The `bid` table may raise the answer
   and never lower it.** A row exists only for a bid that was accepted, so the table can be
   late but it cannot be wrong. In normal running it never holds more than Redis does, and the
   snapshot stands. It holds more only if Redis lost the auction's state, or had it rebuilt
   from the table while the table was behind (point 4). Then the row is an accepted bid that
   Redis no longer knows about, it wins, and the close logs at `ERROR`.
3. **Closing can be repeated.** A second call finds the status already `CLOSED` and a hash that
   can no longer change, and returns the same answer. The MySQL row moves from `ACTIVE` to
   `SETTLED` by compare-and-set only after Redis has answered. If the service stops between the
   two, MySQL still says `ACTIVE`, the next poll (or another instance) closes again and reaches
   the same winner. An error while closing one auction does not stop the others in that poll.
4. **Missing is not empty.** If Redis holds no hash for the auction, the script says so
   instead of returning blanks, and the scheduler decides from the `bid` table alone and logs
   at `ERROR`. A hash that is present but cannot be read is an error and is retried. Neither is
   treated as "nobody bid".
5. **The result is written whole.** The statement that settles the row writes the winner, the
   winning amount and the highest bidder together. Before, the last two were left to the bid
   consumer, so a settled row could show the winning amount next to an earlier bidder or none.
6. **A failed settlement leaves the auction closed.** Nothing sets Redis back to `ACTIVE`.
7. **The floor is written before the status, at both ends.** Opening an auction, and restoring
   one at startup, used to set the status to `ACTIVE` and then write the highest-bid hash.
   `place_bid.lua` reads a missing hash as a floor of zero, so a bid that landed between the
   two commands was accepted and answered 201, and then overwritten when the hash was written.
   Both now write the hash first.
8. **A bid has to fit the column.** The request is refused unless the amount has at most 8
   integer and 2 decimal digits, which is what `DECIMAL(10, 2)` holds. Redis would accept any
   number, and it accepts before MySQL sees anything: a larger amount was answered 201, its
   row could never be inserted, and with the winner now coming from Redis the statement that
   settles the row would have failed on every poll, leaving the auction impossible to close.

Points 7, 8 and the second half of 2 were not in the first version of this change. A review of
it, by a reader who had not written it, found them: three ways an accepted bid could still fail
to count, two of which had been harmless only because the old close asked the table. Reading
the winner from Redis is what made them matter.

## Consequences

- `AuctionCloseIT` is the first test that boots the auction service whole, against the MySQL
  image and schema docker-compose uses, with Redis, Kafka and the scheduler on its production
  schedule. Nothing in it calls the scheduler. It holds the `bid` table back by stopping the
  consumer that fills it, which is what consumer lag is, and does not change any production
  setting to do so. The cases that need a fault or an exact ordering of two commands are unit
  tests: `AuctionLifecycleSchedulerTest`, `AuctionCloserTest`, `AuctionStateWarmerTest`,
  `PlaceBidRequestValidationTest`.
- Each fix was reverted on its own, eleven in all, and the tests were run each time. Every
  revert turned at least one test red. Putting the winner back on the `bid` table fails four
  cases of `AuctionCloseIT`; a close script that does not close fails three; the other nine
  fail between one and three tests each. The two orderings in point 7 are caught by unit tests
  only: the window between the two commands is too short for a test on the running service to
  hit on purpose.
- `loadtest/auction-close.js` ends an auction in the middle of a rush of 100 bidders. On the
  build before this change the lot went to a lower bid in both runs (the figures above). On
  this build the winner's bid was the highest amount any client had been answered 201 for, in
  both runs: 210.65 of 1,722 accepted bids, and 258.87 of 2,383. The bid path itself is
  unchanged apart from the amount check; four fresh-start runs of `auction-bid.js`, alternating
  builds, gave 889 and 1,077 bids/s before and 1,015 and 1,164 after, which is inside the
  spread this machine shows between identical runs.
- A close now reads MySQL once more than it strictly needs to in normal running. It happens
  once per auction, off the bid path.
- An auction closes when the script runs, which is up to one poll interval (one second) after
  its end time. A bid in that second is accepted and can win. The rule is the one a bidder can
  observe: a bid that was answered 201 counts, and after the first refusal none does.
- **What this does not do.**
  - It does not retry a failed settlement. The lot stays `SETTLED` with its winner, closed to
    bids, with no order. That is the next change ([ADR-0010](0010-settlement-goes-forward.md)),
    and this one removes the state it would have had to untangle first (Redis open, MySQL
    decided).
  - It is only as durable as Redis. With AOF `everysec`, a hard crash can lose about the last
    second of accepted bids from the hash and the stream alike, and the winner is then the
    highest bid that survived. This is the bound ADR-0005 already states for an accepted bid.
  - If Redis loses an auction's state altogether, a bid that was accepted but had not reached
    the `bid` table by the close is not on any record the close can read, and it does not
    count. The table catches whatever did arrive; it cannot produce what never will.
  - A bid whose Redis call times out at the client (200 ms) is answered 500, and Redis may have
    applied it all the same. That bid counts, and can win, without its bidder having been told
    201. The load test met this 15 times in one leg on a busy machine.
