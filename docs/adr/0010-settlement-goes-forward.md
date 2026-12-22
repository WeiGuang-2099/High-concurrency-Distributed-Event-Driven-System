# 10. A settlement goes forward until the order exists

Date: 2026-12-22
Status: Accepted. Replaces the compensation in
[ADR-0003](0003-replace-seata-with-compensation-saga.md)

## Context

When a lot closes with a winner, two things have to happen in two other services: ticket-service
holds a ticket for the winner, and order-service creates the order the winner pays.
[ADR-0003](0003-replace-seata-with-compensation-saga.md) made that a saga. It reserves, then
creates the order, and if the order fails it releases the ticket again, "so the scheduler reverts
the auction to ACTIVE and retries". Most of that was not true of the code:

- **Nothing retried.** The row was set to `SETTLED` before the first call was made, so a settlement
  that failed looked exactly like one that had finished. The revert to `ACTIVE` matched no row, and
  [ADR-0009](0009-winner-from-the-closing-snapshot.md) removed what was left of it. One restart of
  order-service at the wrong moment was enough: a winner, no order, and a line in the log.
- **The compensation could take the ticket away from an order that exists.** The order call can
  fail after the order has been committed. The answer gets lost, or order-service fails to schedule
  the order's timeout, which it does after the commit, and answers 500. The release then put the
  ticket back on sale, and the winner had an order they could pay.
- **A retry would have made it worse.** A second reserve took a second ticket: `settleReserve` was
  not idempotent at all. `createFromAuction` looked for an order first and inserted one if it found
  none, with nothing in the schema behind it, so two requests at the same time made two orders.
- **Closing waited for settling.** Both ran on the scheduler's one thread, and Feign waits 60
  seconds for an answer unless told otherwise. A lot takes bids until it is closed, so while one
  settlement hung, every other lot stayed open past its end.

The tests written for this change failed on the old code for these reasons: all 11 cases
`SettlementRecoveryIT` had by then, 3 of 7 in `SettleReservationIT`, 3 of 6 in `AuctionOrderIT`. In
the last of them the first two simultaneous requests already left two orders.

Alternatives considered:

1. **Keep the compensation and retry around it.** Besides the case above, it gives the ticket away
   between two attempts. Somebody else can have it by the next one, and then the winner has lost it
   because order-service was restarted.
2. **Let events drive it.** The close publishes "won", ticket-service reacts, and order-service
   reacts to that. The close would need an outbox, which auction events do not have
   ([ADR-0007](0007-transactional-outbox-for-mysql-backed-paths.md)), each service would have to
   know what comes after it, and no single place would say which lots are unfinished.
3. **Record how far an attempt got, and resume there.** It saves one call that is answered from an
   index, and the record is wrong in exactly the case that matters: a crash between the call and
   the record.
4. **A workflow engine.** For two calls made once per auction, the same objection as to Seata: one
   more thing that has to be up before anything can settle.

## Decision

1. **"Closed" and "settled" are two states.** Closing writes the winner and the price and sets the
   row to `SETTLING`. It becomes `SETTLED` when the order exists, and only then is anybody told.
2. **A settlement only goes forward.** Nothing is released when a call fails. The attempt is
   repeated from the start until both calls have succeeded.
3. **One reservation and one order per auction, and the schema says so.** `reservation.auction_id`
   and `orders.auction_id` (generated from the order's type and reference) are unique. Both
   services insert first and look only if the key is taken, so two requests at once end up with one
   row and the same answer. In ticket-service the insert comes before any stock is touched. The
   other way round, a repeated request for the last ticket finds none left, because it has it
   already. A row that does not match the request (another winner, another price, a reservation
   that was released) is answered 409 and not passed off as the result.
4. **MySQL alone says whether there is a ticket.** A buyer's reserve asks Redis first and takes its
   no for an answer ([ADR-0002](0002-redis-lua-for-oversell-protection.md)). The count in Redis can
   be too low: a script that ran after its caller had stopped waiting, a hold that lapsed while
   Redis was away. That costs a buyer a ticket. A settlement would get the same no at every attempt
   and be given up over a ticket that exists. So it takes the ticket in MySQL, with the same
   guarded `UPDATE` as everybody else, and tells Redis after the commit.
5. **The row is the work list.** It holds the number of attempts and when the next one is due. An
   instance claims a lot by raising the count it has read, which works for one instance only, and
   the claim lasts 30 seconds. If the instance dies, the lot comes up again after that. A late
   report from an old owner that its attempt failed is ignored. That the order exists is true
   whoever says it. All times are the database's, so instances do not compare clocks. The wait
   between attempts doubles from one second to one minute.
6. **Closing lots waits for nobody.** Settling has its own schedule and its own thread, and its two
   calls have to be answered within 5 seconds (1 to connect). Kafka gets no more than that either:
   the jobs that open and close lots send events, and a producer that has not been in touch with
   Kafka lately waits a minute for it by default.
7. **It is given up only for lack of a ticket.** If ticket-service refuses (any 4xx), none is held
   for the winner. That can still change while a buyer holds a ticket without paying for it, which
   lasts 30 minutes at most. So the lot becomes `SETTLEMENT_FAILED` after 35 minutes of refusals
   without a break, or at once if it names no ticket type. An outage is a break, and so is time in
   which nobody asked because auction-service was down itself: a buyer may have taken the ticket in
   the meantime. `SETTLEMENT_FAILED` is final and visible, and one statement puts the lot back
   (README, Failed Settlements). Every other failure leaves open what the services have done. It is
   repeated for as long as it takes, at `ERROR` once the wait has reached a minute.
8. **What the winner pays is fixed at the close.** The bid consumer used to raise the row's highest
   bid whatever its status. During a long settlement a late bid row could have changed the price of
   the next attempt. It now does so only while the lot is `ACTIVE`.
9. **A lot has to name a ticket type.** Creating one without it is refused. It could be bid on and
   won like any other, and could never settle.

Three of these were not in the first version of this change. A review by a reader who had not
written it found point 4 and the last break in point 7. It also found that on a database that was
not upgraded the missing unique key on `orders` would have gone unnoticed, and a repeat would have
made a second order. The insert now names the generated column, so that it fails there. The limit
on Kafka in point 6 came out of running the real services with Kafka stopped.

## Consequences

- `SettlementRecoveryIT` runs the whole auction-service with its schedulers and lets lots end while
  the two services behind it are down, answer 500, drop the connection, hang or refuse. Nothing in
  it calls the settlement. That repeated and simultaneous requests get one ticket and one order is
  tested in the services themselves, against MySQL (`SettleReservationIT`, `AuctionOrderIT`).
- Each part was undone on its own, 57 in all, and the tests were run each time. 56 of them turned
  at least one test red. The other is the locking read in order-service after the key was found
  taken: that transaction has read nothing before, so there a plain read sees the same row. In
  ticket-service, which has read the stock by then, the same change fails. This was done twice, and
  the second time was not a formality. A test written after the review took the unique key off
  `orders` and put it back when it was done, and from then on the schema could lose the key without
  any test noticing. The test now works on a copy of the table.
- `loadtest/settlement-outage.mjs` ends 50 lots in the same second while the services behind them
  are in trouble ([Scenario 9](../../loadtest/REPORT.md)). With order-service away for 20 seconds,
  the old build left all 50 winners without an order and all 50 lots marked as settled. This one
  had an order for every winner 17 seconds after the outage. With both services taking a second to
  answer, the old build took bids on the last lot for 101.5 seconds after its end; this one had
  closed all of them after 0.7. When the answer to the order was lost, the old build gave back 50
  tickets that had been sold, and this one none.
- The same was done to the three real services: order-service stopped, auction-service killed half
  way through, the last ticket held by a buyer, Kafka stopped. Each lot with a winner ended with
  one ticket held and one order. With Kafka away from the start, the old build closed the first of
  four lots 81 seconds after its end and had not closed the fourth after 380. Now they are 3 and 22
  seconds late.
- Buying a ticket did not get slower by anything that can be measured, although the reservation
  table has a unique key more: 233 and 244 reserves a second, against 234 and 239 before.
- The states are visible to clients. A page that treats every status but `ACTIVE` as "over" would
  announce a sale that is not one yet. The lot page keeps asking while a lot is `SETTLING`, and
  tells the winner that the order is on its way.
- The three services change together. An older ticket-service ignores the auction id it is sent and
  takes another ticket at every repeat; a newer one cannot serve a request without it. Stop
  auction-service first and start it last.
- One instance settles one lot at a time. While a service hangs that is up to 12 seconds a lot,
  which delays other settlements and nothing else. More instances share the work.
- A settlement and a buyer can want the last ticket at the same moment, after Redis has let the
  buyer in. Whoever reaches the row first has it. A buyer who comes second is refused by MySQL.
- **What this does not do.**
  - It does not make sure that anybody hears of it. `AuctionSettled` is sent once the row says
    `SETTLED`, without an outbox. If the service dies in between, or Kafka is away for longer than
    the producer waits, the winner has an order, sees it on the page, and gets no notification. The
    limit in point 6 makes that likelier after a quiet spell, five seconds instead of sixty. A lost
    notification can be lived with, a bid accepted after the end cannot.
  - Nobody is told of a lot that ends as `SETTLEMENT_FAILED` except by the log and by the lot page.
    There is no event for it, and the event store goes on showing the lot as `ACTIVE`.
  - If the order was made, its answer was lost, and no attempt gets through for the next 30
    minutes, then the order has expired by the time it is found. The lot becomes `SETTLED` with an
    order that can no longer be paid. Opening such an order again belongs with the payment work,
    where a payment can be running while an order expires.
  - It does not look after the ticket once the order exists. The winner's reservation is not
    confirmed when they pay and not released when they do not (README, Known Gaps).
  - It does not repair lots that an earlier version left `SETTLED` without an order.
