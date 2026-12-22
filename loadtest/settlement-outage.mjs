// What becomes of the winners when the services behind a settlement are in trouble just as a
// room full of auctions ends. LOTS auctions, one bid on each, all ending in the same second.
// It measures
//   - how late each lot was closed: until then it still took bids
//   - how many winners had their order once the trouble was over
//
// The script plays ticket-service and order-service itself, so that the trouble begins and
// ends on a clock (TROUBLE):
//   none   both answer at once
//   down   order-service answers 503 until OUTAGE_SECONDS after the lots ended
//   slow   both take SLOW_MS to answer
//   lost   order-service makes the order, and the connection breaks before the first answer
//          for each lot is sent
//
// Like the real services it makes one reservation and one order per auction, however often it
// is asked. Whether they really do is what SettleReservationIT and AuctionOrderIT test.
//
// Start auction-service as described in auction-close.js, with its ticket and order clients
// pointed at STUB_PORT, and nothing else on that port (not settlement-stub.mjs). Then:
//   node loadtest/settlement-outage.mjs
//   TROUBLE=slow SLOW_MS=1000 node loadtest/settlement-outage.mjs
//
// Environment:
//   BASE_URL        auction-service                          (default http://127.0.0.1:8081)
//   STUB_PORT       where this script listens                (default 18090)
//   LOTS            how many auctions end together, max 100  (default 50)
//   TROUBLE         none | down | slow | lost                (default down)
//   OUTAGE_SECONDS  how long "down" lasts                    (default 20)
//   SLOW_MS         how slow "slow" is                       (default 1000)
//   PATIENCE        seconds after the trouble to wait for the orders (default 60, and for
//                   "slow" what LOTS settlements in a row take on top)
//
// Exits with 1 if a winner is left without an order, or a ticket was given back.
import { createServer } from 'node:http';

const BASE = process.env.BASE_URL || 'http://127.0.0.1:8081';
const STUB_PORT = Number(process.env.STUB_PORT || 18090);
const LOTS = Math.min(100, Number(process.env.LOTS || 50));
const TROUBLE = process.env.TROUBLE || 'down';
const OUTAGE_SECONDS = Number(process.env.OUTAGE_SECONDS || 20);
const SLOW_MS = Number(process.env.SLOW_MS || 1000);
const ONE_SETTLEMENT_MS = TROUBLE === 'slow' ? 2 * SLOW_MS : 0;
const PATIENCE = Number(process.env.PATIENCE || 60 + (LOTS * ONE_SETTLEMENT_MS) / 1000);
const LEAD_SECONDS = 3;    // from creating the lots to opening them
const LIFE_SECONDS = 12;   // from opening them to their end

if (!['none', 'down', 'slow', 'lost'].includes(TROUBLE)) {
  console.error(`TROUBLE=${TROUBLE} is not one of none, down, slow, lost`);
  process.exit(2);
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/* ---------- ticket-service and order-service ---------- */

const reservations = new Map();   // ticket type -> reservation id; each lot has its own type
const orders = new Map();         // auction id -> order id
const answersLost = new Set();    // auction ids
const calls = { reserve: 0, order: 0, release: 0 };
let lastCallAt = 0;
let endOfOutage = Infinity;

function firstOrSame(map, key) {
  if (!map.has(key)) map.set(key, map.size + 1);
  return map.get(key);
}

const stub = createServer((req, res) => {
  let body = '';
  req.on('data', (chunk) => { body += chunk; });
  req.on('end', async () => {
    const answer = (status, data) => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ code: status, message: 'stub', data }));
    };
    const request = JSON.parse(body || '{}');
    lastCallAt = Date.now();
    if (TROUBLE === 'slow') await sleep(SLOW_MS);

    if (req.url === '/api/tickets/internal/settle-reserve') {
      calls.reserve++;
      answer(200, { reservationId: firstOrSame(reservations, request.ticketTypeId) });
    } else if (req.url === '/api/tickets/internal/settle-release') {
      calls.release++;
      answer(200, null);
    } else if (req.url === '/api/orders/internal/auction') {
      calls.order++;
      if (TROUBLE === 'down' && Date.now() < endOfOutage) return answer(503, null);
      const orderId = firstOrSame(orders, request.auctionId);
      if (TROUBLE === 'lost' && !answersLost.has(request.auctionId)) {
        answersLost.add(request.auctionId);
        return req.socket.destroy();
      }
      answer(200, { id: orderId });
    } else {
      answer(404, null);
    }
  });
});

/* ---------- auction-service ---------- */

async function call(method, path, user, body) {
  const res = await fetch(BASE + path, {
    method,
    headers: {
      'Content-Type': 'application/json',
      ...(user ? { 'X-User-Id': String(user), 'X-Username': `u${user}`, 'X-User-Roles': user === 1 ? 'ADMIN' : 'USER' } : {}),
    },
    body: body && JSON.stringify(body),
  });
  const envelope = await res.json();
  if (!res.ok) throw new Error(`${method} ${path} -> ${res.status} ${envelope.message}`);
  return envelope.data;
}

/** The server reads these as its own wall-clock time, so they are local, not toISOString(). */
function localDateTime(epochMs) {
  const d = new Date(epochMs);
  const p = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

/** The state of our lots: they are the newest ones, so one page of the list has them all. */
async function readLots(ids) {
  const page = await call('GET', '/api/auctions?page=0&size=100');
  return page.items.filter((lot) => ids.has(lot.id));
}

function spread(values) {
  if (values.length === 0) return 'none';
  const sorted = [...values].sort((a, b) => a - b);
  const at = (q) => (sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] / 1000).toFixed(1);
  return `first ${at(0)} s, median ${at(0.5)} s, last ${at(1)} s`;
}

/* ---------- the run ---------- */

await new Promise((resolve, reject) => {
  stub.once('error', reject);
  stub.listen(STUB_PORT, '127.0.0.1', resolve);
});

// A whole second: the service stores no fractions.
const opensAt = Math.ceil(Date.now() / 1000 + LEAD_SECONDS) * 1000;
const endsAt = opensAt + LIFE_SECONDS * 1000;
endOfOutage = endsAt + OUTAGE_SECONDS * 1000;

const ids = new Set();
for (let i = 0; i < LOTS; i++) {
  const lot = await call('POST', '/api/admin/auctions', 1, {
    eventName: `outage ${opensAt} #${i + 1}`,
    ticketTypeId: i + 1,
    startingPrice: '100.00',
    startTime: localDateTime(opensAt),
    endTime: localDateTime(endsAt),
  });
  ids.add(lot.id);
}

while ((await readLots(ids)).some((lot) => lot.status !== 'ACTIVE')) {
  if (Date.now() > endsAt - 3000) throw new Error('the lots did not open in time');
  await sleep(200);
}
let bidder = 100;
for (const id of ids) {
  await call('POST', `/api/auctions/${id}/bids`, ++bidder, { amount: '150.00' });
}
console.log(`${LOTS} lots are open, each with one bid. TROUBLE=${TROUBLE}`);

await sleep(endsAt - Date.now());
const closedAfter = new Map();
const settledAfter = new Map();
const giveUpAt = (TROUBLE === 'down' ? endOfOutage : endsAt) + PATIENCE * 1000;
while (Date.now() < giveUpAt) {
  const lots = await readLots(ids);
  const now = Date.now() - endsAt;
  for (const lot of lots) {
    if (lot.status !== 'ACTIVE' && !closedAfter.has(lot.id)) closedAfter.set(lot.id, now);
    if (lot.status === 'SETTLED' && !settledAfter.has(lot.id)) settledAfter.set(lot.id, now);
  }
  // A build can say SETTLED before it has made its calls. To be fair to it, look on until
  // nobody has called for a while, and the outage is over.
  const quiet = Date.now() - lastCallAt > 3000 + ONE_SETTLEMENT_MS;
  if (settledAfter.size === LOTS && quiet && (TROUBLE !== 'down' || Date.now() > endOfOutage + 5000)) break;
  await sleep(100);
}

const withoutOrder = [...ids].filter((id) => !orders.has(id));
const saysSettled = withoutOrder.filter((id) => settledAfter.has(id));
const pass = withoutOrder.length === 0 && calls.release === 0;

console.log('================= RESULT =================');
console.log(`closed after its end:        ${spread([...closedAfter.values()])}   (${closedAfter.size} of ${LOTS})`);
console.log(`SETTLED after its end:       ${spread([...settledAfter.values()])}   (${settledAfter.size} of ${LOTS})`);
console.log(`calls:                       ${calls.reserve} reserve, ${calls.order} order, ${calls.release} release`);
console.log(`winners with an order:       ${LOTS - withoutOrder.length} of ${LOTS}`);
console.log(`SETTLED without an order:    ${saysSettled.length}`);
console.log(`EVERY WINNER HAS AN ORDER, NO TICKET WAS GIVEN BACK  =>  ${pass ? 'PASS' : 'FAIL'}`);
console.log('=========================================');

stub.closeAllConnections();
stub.close();
process.exitCode = pass ? 0 : 1;
