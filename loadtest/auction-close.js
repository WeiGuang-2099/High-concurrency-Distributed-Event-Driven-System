// Auction-close load test: bidders keep raising on ONE auction until the service turns them
// away, and the auction ends on its own clock in the middle of the rush. It checks the thing
// auction-bid.js cannot, because that script's auction never ends:
//   - the highest accepted bid wins: the lot goes to whoever placed the last bid to be
//     answered 201, however far the MySQL bid table was behind when the auction closed
//   - closed means closed: once a bidder has been refused, no later bid of theirs is accepted
//   - no lost bids: every accepted (201) bid ends up as a MySQL row
//
// A bid is accepted in Redis and reaches MySQL later (outbox stream -> Kafka -> consumer),
// and under this load the consumer is seconds behind. A close that asks MySQL who won picks
// an earlier bid. See docs/adr/0009-winner-from-the-closing-snapshot.md.
//
// Two checks, and they are not equally strong. The one in teardown() fails the run (non-zero
// exit): it compares the winner with the highest bid ROW, so it depends on the rows having
// drained, which it can only judge by the count standing still. The one printed after the k6
// summary compares the winner with the highest amount this client was answered 201 for. It
// needs nothing from MySQL and is the one to believe if the two disagree, but k6 gives
// handleSummary() no way to fail the run, so read it.
//
// Hits auction-service DIRECTLY (default :8081), like auction-bid.js, with the X-User-*
// headers the gateway would add. Start it with the flags from that script, plus two that
// point its ticket and order clients at the stub, so that settling the lot has something
// to call:
//   node loadtest/settlement-stub.mjs 18090
//   java -jar auction-service/target/auction-service-1.0.0-SNAPSHOT.jar \
//     --server.tomcat.accept-count=1000 --server.tomcat.max-connections=4096 \
//     --server.tomcat.threads.max=300 --server.tomcat.max-keep-alive-requests=-1 \
//     --eureka.client.enabled=false --spring.cloud.config.enabled=false \
//     "--spring.cloud.discovery.client.simple.instances.ticket-service[0].uri=http://127.0.0.1:18090" \
//     "--spring.cloud.discovery.client.simple.instances.order-service[0].uri=http://127.0.0.1:18090"
//
// Parameters (via -e KEY=VALUE):
//   BASE_URL        target base url                          (default http://localhost:8081)
//   VUS             concurrent bidders                       (default 100)
//   LIFE_SECONDS    how long the auction stays open          (default 12)
//   START_PRICE     auction starting price                   (default 100)
//   TICKET_TYPE_ID  ticket type the lot is for; the stub accepts any (default 1)
//
// Run (the --local-ips spread is needed on Windows, see auction-bid.js):
//   k6 run --local-ips=127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5 loadtest/auction-close.js

import http from 'k6/http';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import exec from 'k6/execution';
import { textSummary } from 'https://jslib.k6.io/k6-summary/0.0.2/index.js';

const BASE     = __ENV.BASE_URL || 'http://localhost:8081';
const VUS      = parseInt(__ENV.VUS || '100', 10);
const LIFE     = parseInt(__ENV.LIFE_SECONDS || '12', 10);
const START    = parseFloat(__ENV.START_PRICE || '100');
const TICKET   = parseInt(__ENV.TICKET_TYPE_ID || '1', 10);

const accepted     = new Counter('bid_accepted');             // 201: new highest bid
const tooLow       = new Counter('bid_too_low');              // 400: lost the race to a higher bid
const refused      = new Counter('bid_refused_closed');       // 400: the auction is not active
const afterRefusal = new Counter('bid_accepted_after_refusal'); // 201 after this bidder was refused
const errors       = new Counter('bid_errors');               // anything else the server said
const dialErrors   = new Counter('client_dial_errors');       // status 0: never reached the server
const acceptedAmt  = new Trend('accepted_amount');            // its max is the highest accepted bid

export const options = {
  dns: { ttl: '1h', select: 'first', policy: 'preferIPv4' },
  hosts: { 'localhost:8081': '127.0.0.1:8081' },
  scenarios: {
    // Runs past the end of the auction, so that every bidder meets the close.
    rush: { executor: 'constant-vus', vus: VUS, duration: `${LIFE + 6}s`, gracefulStop: '10s' },
  },
  thresholds: {
    bid_errors: ['count<1'],
    bid_accepted: ['count>0'],
    bid_refused_closed: ['count>0'],          // the rush did outlast the auction
    bid_accepted_after_refusal: ['count<1'],
    client_dial_errors: ['count<20'],
  },
  setupTimeout: '60s',
  // teardown waits for the auction to be settled and for the bid rows to drain into MySQL.
  teardownTimeout: '420s',
};

const JSON_HEADERS = { 'Content-Type': 'application/json' };
const ADMIN = { ...JSON_HEADERS, 'X-User-Id': '1', 'X-Username': 'admin', 'X-User-Roles': 'ADMIN' };

// Each iteration bids a unique, globally increasing amount, and each amount has its own
// bidder, so a bidder id names exactly one bid.
function amountOf(iteration) { return (START + 0.01 * (iteration + 1)).toFixed(2); }
function bidderOf(iteration) { return iteration + 2; }           // never uid 1 (admin)
function amountOfBidder(uid) { return amountOf(uid - 2); }

export function setup() {
  const stamp = Date.now();
  const startAt = Date.now() + 2000;
  // The server reads these as its own wall-clock time, so they are local, not toISOString().
  const r = http.post(`${BASE}/api/admin/auctions`, JSON.stringify({
    eventName: `k6 close rush ${stamp}`,
    description: 'load test auction that ends mid-rush',
    ticketTypeId: TICKET,
    startingPrice: START.toFixed(2),
    startTime: localDateTime(startAt),
    endTime: localDateTime(startAt + LIFE * 1000),
  }), { headers: ADMIN });
  if (r.status !== 201) throw new Error(`auction create failed: ${r.status} ${r.body}`);
  const auctionId = r.json('data.id');

  for (let i = 0; i < 60; i++) {
    const d = http.get(`${BASE}/api/auctions/${auctionId}`);
    if (d.status === 200 && d.json('data.status') === 'ACTIVE') {
      console.log(`setup: auctionId=${auctionId} ACTIVE for about ${LIFE}s, start=${START.toFixed(2)} vus=${VUS}`);
      return { auctionId };
    }
    sleep(0.25);
  }
  throw new Error(`auction ${auctionId} never became ACTIVE`);
}

let sawClosed = false;   // per bidder (each VU has its own copy)

export default function (data) {
  const i = exec.scenario.iterationInTest;
  const uid = bidderOf(i);
  const amount = amountOf(i);
  const res = http.post(`${BASE}/api/auctions/${data.auctionId}/bids`,
    JSON.stringify({ amount }),
    { headers: { ...JSON_HEADERS, 'X-User-Id': String(uid), 'X-Username': `u${uid}`, 'X-User-Roles': 'USER' } });
  if (res.status === 0) { dialErrors.add(1); return; }
  const code = safeCode(res);
  const message = String(safeMessage(res));
  if (code === 200) {
    accepted.add(1);
    acceptedAmt.add(Number(amount));
    if (sawClosed) afterRefusal.add(1);
  } else if (code === 400 && message.includes('Bid too low')) {
    tooLow.add(1);
  } else if (code === 400 && message.includes('not active')) {
    refused.add(1);
    sawClosed = true;
    sleep(0.25);         // keep knocking, slowly, until the scenario ends
  } else {
    errors.add(1);
  }
}

export function teardown(data) {
  const id = data.auctionId;

  // 1. The schedulers close and settle the lot on their own; wait for the row to say so.
  let auction = null;
  for (let i = 0; i < 120; i++) {
    auction = http.get(`${BASE}/api/auctions/${id}`).json('data');
    if (!['ACTIVE', 'SETTLING'].includes(auction.status)) break;
    sleep(0.5);
  }

  // 2. Wait for the bid consumer to drain: the row count stands still for ten seconds.
  //    Give up early if no row shows up at all, so the run fails instead of timing out.
  const waitStart = Date.now();
  let total = -1, stable = 0;
  while (Date.now() - waitStart < 240000) {
    const t = bidCount(id);
    if (t === total && t > 0) {
      if (++stable >= 5) break;
    } else {
      stable = 0;
      total = t;
    }
    if (t <= 0 && Date.now() - waitStart > 30000) break;
    sleep(2);
  }

  // 3. The highest persisted bid. Once the rows have drained these are the accepted bids
  //    (handleSummary checks the count against the 201s).
  let top = null;
  for (let page = 0; page * 100 < total; page++) {
    const r = http.get(`${BASE}/api/auctions/${id}/bids?page=${page}&size=100`);
    for (const item of r.json('data.items')) {
      if (top === null || Number(item.amount) > Number(top.amount)) top = item;
    }
  }
  auction = http.get(`${BASE}/api/auctions/${id}`).json('data');

  const winnerPass = auction.status === 'SETTLED' && top !== null
    && String(auction.winnerId) === String(top.bidderId);

  console.log('================= RESULT =================');
  console.log(`auction ${id} status:               ${auction.status}`);
  console.log(`bid rows drained after:           ${((Date.now() - waitStart) / 1000).toFixed(0)}s (${total} rows)`);
  console.log(`highest bid on record:            ${top ? Number(top.amount).toFixed(2) : 'none'} by bidder ${top ? top.bidderId : '-'}`);
  console.log(`lot went to:                      bidder ${auction.winnerId}` +
    (auction.winnerId ? `, whose bid was ${amountOfBidder(Number(auction.winnerId))}` : ''));
  console.log(`HIGHEST BID WINS: winner placed the highest bid  =>  ${winnerPass ? 'PASS' : 'FAIL - THE LOT WENT TO A LOWER BID!'}`);
  console.log('(the accepted-vs-persisted reconciliation follows after the k6 summary)');
  console.log('=========================================');
  if (!winnerPass) {
    throw new Error(`auction ${id}: winner ${auction.winnerId} did not place the highest bid ` +
      `(${top ? Number(top.amount).toFixed(2) + ' by ' + top.bidderId : 'no bid rows'})`);
  }
}

// The client-side view: the highest amount that was answered 201, and how many were.
export function handleSummary(data) {
  let block = '';
  try {
    const acceptedCount = data.metrics.bid_accepted ? data.metrics.bid_accepted.values.count : 0;
    const highestAccepted = data.metrics.accepted_amount
      ? Number(data.metrics.accepted_amount.values.max).toFixed(2) : 'none';
    // setup data is not available here; recover the auction by its creation-time order.
    const latest = http.get(`${BASE}/api/auctions?page=0&size=1`).json('data.items')[0];
    const persisted = bidCount(latest.id);
    const winnersBid = latest.winnerId ? amountOfBidder(Number(latest.winnerId)) : 'none';
    block = [
      '', '============ CLIENT-SIDE CHECK ==========',
      `auction ${latest.id}: highest amount answered 201 = ${highestAccepted}, winner's bid = ${winnersBid}`,
      `HIGHEST ACCEPTED BID WINS  =>  ${highestAccepted === winnersBid ? 'PASS' : 'FAIL'}`,
      `accepted by Redis (201s) = ${acceptedCount}, persisted in MySQL = ${persisted}`,
      `NO LOST BIDS: persisted == accepted  =>  ${persisted === acceptedCount ? 'PASS' : 'FAIL - BIDS LOST IN THE PIPELINE!'}`,
      '=========================================', '',
    ].join('\n');
  } catch (e) {
    block = `\nCLIENT-SIDE CHECK skipped (${e}); compare accepted_amount max with the winner's bid from teardown by hand.\n`;
  }
  return { stdout: textSummary(data, { indent: ' ', enableColors: true }) + block };
}

function bidCount(auctionId) {
  const r = http.get(`${BASE}/api/auctions/${auctionId}/bids?page=0&size=1`);
  try { return r.json('data.total'); } catch (e) { return -1; }
}

function localDateTime(epochMs) {
  const d = new Date(epochMs);
  const p = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

function safeCode(res) {
  try { return res.json('code'); } catch (e) { return res.status; }
}

function safeMessage(res) {
  try { return res.json('message'); } catch (e) { return res.body; }
}
