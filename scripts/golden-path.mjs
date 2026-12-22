// Golden-path smoke test: the two journeys a visitor can take, end to end, through the
// gateway of a running stack. It creates its own users, ticket types and auction, so it can
// be run repeatedly and against a database that already has data in it.
//
//   node scripts/golden-path.mjs
//
// Environment:
//   GATEWAY_URL             default http://localhost:8080
//   ADMIN_USERNAME/PASSWORD default: the admin seeded for local development
//   SMOKE_AUCTION_SECONDS   how long the test auction stays open, default 12
//
// Exit code 0 when every step passed, 1 otherwise. Takes about half a minute, most of it
// waiting for the auction to close.

import {
  GATEWAY_URL,
  PushSession,
  Report,
  awaitGatewayRoutes,
  call,
  cents,
  ensureUser,
  eventually,
  expect,
  localDateTime,
  loginAsAdmin,
  must,
  payOrder,
} from './lib/client.mjs';

const AUCTION_SECONDS = Number(process.env.SMOKE_AUCTION_SECONDS || 12);
const run = Date.now().toString(36);
// Ticket types hang off a numeric event id the admin chooses; derive two unused ones.
const ticketEventId = 900_000_000 + (Date.now() % 90_000_000);
const lotEventId = ticketEventId + 1;

const report = new Report();
console.log(`Golden path against ${GATEWAY_URL}`);

try {
  await awaitGatewayRoutes();
} catch (e) {
  console.error(`\n${e.message}`);
  process.exit(1);
}

const stockOf = async (token, eventId, ticketType) => {
  const stocks = await must('GET', `/api/tickets/events/${eventId}`, { token });
  return stocks.find((s) => s.ticketType === ticketType);
};

const notificationsOf = async (token) => (await must('GET', '/api/notifications', { token })).content;

// ---------------------------------------------------------------------------------------
report.journey('Accounts');

const admin = await report.step('the seeded admin can log in', () => loginAsAdmin());
const [buyer, alice, bob] =
  (await report.step('three new users can register, log in and read their profile', () =>
    Promise.all([
      ensureUser(`smoke_${run}_buyer`),
      ensureUser(`smoke_${run}_alice`),
      ensureUser(`smoke_${run}_bob`),
    ]),
  )) ?? [];

await report.step('a user without the admin role cannot create an auction', async () => {
  const res = await call('POST', '/api/admin/auctions', {
    token: buyer.token,
    body: {
      eventName: 'not allowed',
      ticketTypeId: 1,
      startingPrice: 1,
      startTime: localDateTime(new Date(Date.now() + 60_000)),
      endTime: localDateTime(new Date(Date.now() + 120_000)),
    },
  });
  expect(res.status === 403, `expected 403, got: ${res.describe()}`);
});

const accountsReady = admin && buyer && alice && bob;

// ---------------------------------------------------------------------------------------
// Journey 1: buy tickets at a fixed price.
//   reserve -> order -> pay -> reservation confirmed -> notifications
// ---------------------------------------------------------------------------------------
if (accountsReady) {
  report.journey('Ticket purchase');

  const TYPE = 'General Admission';
  const TOTAL = 5;
  const PRICE = 89.5;
  const QUANTITY = 2;

  await report.step(`admin puts ${TOTAL} tickets on sale at $${PRICE.toFixed(2)}`, async () => {
    const stock = await must('POST', '/api/admin/tickets', {
      token: admin,
      body: { eventId: ticketEventId, ticketType: TYPE, totalQuantity: TOTAL, price: PRICE },
    });
    expect(cents(stock.price) === cents(PRICE), `the created stock has price ${stock.price}, expected ${PRICE}`);
  });

  const listed = await report.step('the buyer sees them with their price and availability', async () => {
    const stock = await stockOf(buyer.token, ticketEventId, TYPE);
    expect(stock, 'the ticket type is not listed');
    expect(cents(stock.price) === cents(PRICE), `listed price is ${stock.price}, expected ${PRICE}`);
    expect(stock.availableQuantity === TOTAL, `available is ${stock.availableQuantity}, expected ${TOTAL}`);
    return stock;
  });

  const reservation = await report.step(`the buyer reserves ${QUANTITY}`, async () => {
    const res = await must('POST', '/api/tickets/reserve', {
      token: buyer.token,
      body: { eventId: ticketEventId, ticketType: TYPE, quantity: QUANTITY },
    });
    const stock = await stockOf(buyer.token, ticketEventId, TYPE);
    expect(
      stock.reservedQuantity === QUANTITY && stock.availableQuantity === TOTAL - QUANTITY,
      `after reserving, stock is ${JSON.stringify(stock)}`,
    );
    return res;
  });

  const order = await report.step('an order for price x quantity is created', async () => {
    // What the purchase page does: the amount is the listed price times the quantity.
    const amount = (cents(listed.price) * QUANTITY) / 100;
    const created = await must('POST', '/api/orders', {
      token: buyer.token,
      body: { reservationId: reservation.reservationId, amount },
    });
    expect(created.status === 'CREATED', `order status is ${created.status}`);
    expect(cents(created.amount) === cents(PRICE) * QUANTITY, `order amount is ${created.amount}`);
    return created;
  });

  await report.step('the buyer pays and the order completes', async () => {
    const paid = await payOrder(buyer.token, order.id);
    if (paid.declines) {
      report.note(`the mock payment provider declined ${paid.declines} time(s) before accepting`);
    }
    const after = await must('GET', `/api/orders/${order.id}`, { token: buyer.token });
    expect(after.status === 'COMPLETED' && after.paidAt, `order after payment is ${JSON.stringify(after)}`);
  });

  await report.step('the tickets are issued: reserved becomes sold', async () => {
    const stock = await stockOf(buyer.token, ticketEventId, TYPE);
    expect(
      stock.soldQuantity === QUANTITY && stock.reservedQuantity === 0 && stock.availableQuantity === TOTAL - QUANTITY,
      `stock after payment is ${JSON.stringify(stock)}`,
    );
  });

  await report.step('the buyer is notified of the reservation and of its confirmation', () =>
    eventually('notifications STOCK_RESERVED and STOCK_CONFIRMED', async () => {
      const types = (await notificationsOf(buyer.token)).map((n) => n.type);
      expect(types.includes('STOCK_RESERVED') && types.includes('STOCK_CONFIRMED'), `has [${types}]`);
      return true;
    }),
  );
}

// ---------------------------------------------------------------------------------------
// Journey 2: win an auction.
//   admin creates -> opens -> bids (pushed live) -> closes -> order -> pay -> notifications
// ---------------------------------------------------------------------------------------
if (accountsReady) {
  report.journey('Auction');

  const START = 120;
  const ALICE_BID = 125;
  const BOB_BID = 130;
  let push;

  const auction = await report.step(`admin creates an auction that runs for ${AUCTION_SECONDS}s`, async () => {
    // The lot is one ticket; settlement reserves it for the winner.
    const lot = await must('POST', '/api/admin/tickets', {
      token: admin,
      body: { eventId: lotEventId, ticketType: 'Front Row', totalQuantity: 1, price: START },
    });
    const now = Date.now();
    const created = await must(
      'POST',
      '/api/admin/auctions',
      {
        token: admin,
        body: {
          eventName: `Smoke test lot ${run}`,
          description: 'Created by scripts/golden-path.mjs',
          ticketTypeId: lot.stockId,
          startingPrice: START,
          startTime: localDateTime(new Date(now + 2000)),
          endTime: localDateTime(new Date(now + 2000 + AUCTION_SECONDS * 1000)),
        },
      },
      201,
    );
    expect(created.status === 'PENDING', `a new auction is ${created.status}`);
    return created;
  });

  await report.step('it opens on time and reports the right time left', async () => {
    const open = await eventually(
      'auction ACTIVE',
      async () => {
        const a = await must('GET', `/api/auctions/${auction.id}`, { token: alice.token });
        expect(a.status === 'ACTIVE', `status is ${a.status}`);
        return a;
      },
      { timeoutMs: 10_000 },
    );
    expect(
      open.remainingSeconds > 0 && open.remainingSeconds <= AUCTION_SECONDS,
      `remainingSeconds is ${open.remainingSeconds} for an auction that closes within ${AUCTION_SECONDS}s`,
    );
    // The home page list is the ten open auctions with the most bids, cached for 30 seconds,
    // so whether this one is on it depends on what else is in the database. It has to answer.
    const hot = await must('GET', '/api/auctions/hot', { token: alice.token });
    expect(Array.isArray(hot), 'the home page list did not return a list');
  });

  if (PushSession.supported) {
    await report.step('a browser session can subscribe to the auction over WebSocket', async () => {
      push = await PushSession.open(alice.token);
      await push.subscribe(`/topic/auction/${auction.id}`);
    });
  } else {
    report.note('live push not checked: this Node has no global WebSocket (needs Node 22+)');
  }

  await report.step('bids are accepted in order and a lower one is refused', async () => {
    await must('POST', `/api/auctions/${auction.id}/bids`, { token: alice.token, body: { amount: ALICE_BID } }, 201);
    await must('POST', `/api/auctions/${auction.id}/bids`, { token: bob.token, body: { amount: BOB_BID } }, 201);
    const low = await call('POST', `/api/auctions/${auction.id}/bids`, {
      token: alice.token,
      body: { amount: ALICE_BID + 1 },
    });
    expect(low.status === 400, `a bid below the highest got: ${low.describe()}`);
  });

  if (push) {
    await report.step('both accepted bids are pushed to the subscriber', () =>
      eventually(
        'two bid updates on the topic',
        () => {
          const amounts = push.received(`/topic/auction/${auction.id}`).map((m) => cents(m.amount));
          expect(
            amounts.includes(cents(ALICE_BID)) && amounts.includes(cents(BOB_BID)),
            `received amounts in cents: [${amounts}]`,
          );
          return true;
        },
        { timeoutMs: 8000 },
      ),
    );
  }

  await report.step('the bid history shows both, highest first', () =>
    eventually('two persisted bids', async () => {
      const page = await must('GET', `/api/auctions/${auction.id}/bids`, { token: alice.token });
      const amounts = page.items.map((b) => cents(b.amount));
      expect(
        amounts.length === 2 && amounts[0] === cents(BOB_BID) && amounts[1] === cents(ALICE_BID),
        `history in cents: [${amounts}]`,
      );
      // An instant with its zone, so a browser can show it in local time.
      expect(/Z$|[+-]\d\d:\d\d$/.test(page.items[0].bidTime), `bidTime has no zone: ${page.items[0].bidTime}`);
      return true;
    }),
  );

  await report.step('it closes and the highest bidder wins', async () => {
    const closed = await eventually(
      'auction SETTLED',
      async () => {
        const a = await must('GET', `/api/auctions/${auction.id}`, { token: alice.token });
        // SETTLING: closed, and the winner's order is not there yet.
        expect(!['ACTIVE', 'SETTLING'].includes(a.status), `still ${a.status}`);
        return a;
      },
      { timeoutMs: (AUCTION_SECONDS + 15) * 1000, intervalMs: 500 },
    );
    expect(closed.status === 'SETTLED', `the auction ended as ${closed.status}`);
    expect(closed.winnerId === bob.id, `winner is user ${closed.winnerId}, expected ${bob.id}`);
    expect(cents(closed.currentHighestBid) === cents(BOB_BID), `final price is ${closed.currentHighestBid}`);
  });

  const order = await report.step('the winner, and only the winner, gets an order for the winning bid', async () => {
    const won = await eventually('an AUCTION order for the winner', async () => {
      const page = await must('GET', '/api/orders', { token: bob.token });
      const found = page.records.find((o) => o.type === 'AUCTION' && o.referenceId === auction.id);
      expect(found, `the winner has ${page.records.length} order(s), none for this auction`);
      return found;
    });
    expect(won.status === 'CREATED', `order status is ${won.status}`);
    expect(cents(won.amount) === cents(BOB_BID), `order amount is ${won.amount}`);
    const losers = await must('GET', '/api/orders', { token: alice.token });
    expect(losers.records.length === 0, `the losing bidder has ${losers.records.length} order(s)`);
    return won;
  });

  await report.step('the winner pays and the order completes', async () => {
    const paid = await payOrder(bob.token, order.id);
    if (paid.declines) {
      report.note(`the mock payment provider declined ${paid.declines} time(s) before accepting`);
    }
    const after = await must('GET', `/api/orders/${order.id}`, { token: bob.token });
    expect(after.status === 'COMPLETED' && after.paidAt, `order after payment is ${JSON.stringify(after)}`);
  });

  await report.step(
    "the lot's ticket is issued to the winner: reserved becomes sold",
    () =>
      eventually(
        'lot stock sold=1 reserved=0',
        async () => {
          const stock = await stockOf(bob.token, lotEventId, 'Front Row');
          expect(
            stock.soldQuantity === 1 && stock.reservedQuantity === 0,
            `after payment the lot is sold=${stock.soldQuantity} reserved=${stock.reservedQuantity}`,
          );
          return stock;
        },
        { timeoutMs: 3000 },
      ),
    { knownGap: 'paying an auction order does not confirm the reservation settlement made (README, Known gaps)' },
  );

  await report.step('the winner is told they won and the other bidder that they were outbid', () =>
    eventually('notifications AUCTION_SETTLED and OUTBID', async () => {
      const winner = (await notificationsOf(bob.token)).map((n) => n.type);
      const loser = (await notificationsOf(alice.token)).map((n) => n.type);
      expect(
        winner.includes('AUCTION_SETTLED') && loser.includes('OUTBID'),
        `winner has [${winner}], other bidder has [${loser}]`,
      );
      return true;
    }),
  );

  push?.close();
}

process.exit(report.finish());
