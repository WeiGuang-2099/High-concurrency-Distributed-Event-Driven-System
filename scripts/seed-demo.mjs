// Demo data for a local stack: a home page of open auctions with bids on them, and two
// events with tickets on sale. Everything goes through the gateway, the same way the admin
// pages and the bidders' browsers would do it, so nothing here bypasses the services.
//
//   node scripts/seed-demo.mjs            create the demo data (does nothing if it is still running)
//   node scripts/seed-demo.mjs --again    start another round of auctions even so
//
// Auctions end, so the data ages: the first one closes about four minutes after seeding, to
// have a closing to watch, and the last after two days. Run it again for a fresh round.
//
// Environment: GATEWAY_URL, ADMIN_USERNAME, ADMIN_PASSWORD as in golden-path.mjs.

import {
  GATEWAY_URL,
  awaitGatewayRoutes,
  call,
  ensureUser,
  eventually,
  localDateTime,
  loginAsAdmin,
  must,
} from './lib/client.mjs';

// Demo accounts for a local database. Listed in the README next to the seeded admin.
const DEMO_PASSWORD = 'demo-pass-2026';
const BIDDERS = ['alice', 'ben', 'chloe'];

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

// lotEvent: the ticket type the winner is given. Ticket types hang off a numeric event id;
// 2001 and up are kept for auction lots so they stay apart from the events on general sale.
// bids: [bidder, amount] in the order they are placed. Every auction gets at least one,
// because the home page lists open auctions by number of bids.
const AUCTIONS = [
  {
    name: 'Harbour Lights Festival: Front Row Pair, Saturday',
    description:
      'Two front-row places for the Saturday headline set on the main stage. Early entry from 5 pm through the east gate; wristbands are collected at the box office with photo ID.',
    lotEvent: 2001,
    seat: 'Front Row Pair',
    startingPrice: 180,
    endsIn: 4 * MINUTE,
    bids: [['alice', 185], ['ben', 195], ['chloe', 210], ['alice', 225], ['ben', 240]],
  },
  {
    name: 'Northside Derby: Halfway Line, Row 3',
    description:
      'One seat on the halfway line for the Northside derby, row 3 of the covered west stand. Kick-off 7:45 pm. The seat is next to the away dugout.',
    lotEvent: 2002,
    seat: 'West Stand Row 3',
    startingPrice: 95,
    endsIn: 12 * MINUTE,
    bids: [['chloe', 100], ['alice', 108], ['chloe', 115], ['ben', 122]],
  },
  {
    name: 'City Philharmonic: Dress Circle Box for Four',
    description:
      'A private box in the dress circle for the season opener. Programme: Dvorak, Cello Concerto in B minor; Sibelius, Symphony No. 2. Interval drinks for four are included.',
    lotEvent: 2003,
    seat: 'Dress Circle Box',
    startingPrice: 320,
    endsIn: 45 * MINUTE,
    bids: [['ben', 330], ['alice', 345], ['ben', 360]],
  },
  {
    name: 'Laneway Comedy Gala: Table for Two',
    description:
      'A reserved table for two, third from the stage, at the closing-night gala. Six acts and a late show. Doors 7 pm, over-18s only.',
    lotEvent: 2004,
    seat: 'Table for Two',
    startingPrice: 60,
    endsIn: 2 * HOUR,
    bids: [['alice', 64], ['chloe', 70]],
  },
  {
    name: 'Grand Prix Sunday: Pit Lane Walk Pass',
    description:
      'Race-day grandstand seat at turn 1, with access to the Sunday morning pit lane walk before the support races. One pass, not transferable after collection.',
    lotEvent: 2005,
    seat: 'Turn 1 Grandstand + Pit Walk',
    startingPrice: 450,
    endsIn: 6 * HOUR,
    bids: [['chloe', 460], ['ben', 480], ['alice', 505], ['chloe', 530]],
  },
  {
    name: 'Midwinter Jazz Sessions: Opening Night',
    description:
      'Two seats at a front cabaret table for the opening night quartet set. The kitchen takes orders until 9 pm; the first set starts at 8:30.',
    lotEvent: 2006,
    seat: 'Cabaret Table Pair',
    startingPrice: 75,
    endsIn: 24 * HOUR,
    bids: [['ben', 80]],
  },
  {
    name: 'State Theatre, The Tempest: Opening Night Stalls',
    description:
      'Centre stalls, row F, for the opening night of The Tempest. Running time 2 hours 40 minutes with one interval. A programme is included.',
    lotEvent: 2007,
    seat: 'Stalls Row F',
    startingPrice: 110,
    endsIn: 48 * HOUR,
    bids: [['alice', 115], ['ben', 121]],
  },
];

// Tickets on general sale, bought at the listed price on /tickets/{eventId}.
const TICKET_EVENTS = [
  {
    eventId: 101,
    title: 'Harbour Lights Festival',
    types: [
      { ticketType: 'General Admission', totalQuantity: 500, price: 89 },
      { ticketType: 'VIP Lounge', totalQuantity: 60, price: 249 },
      { ticketType: 'Early Bird', totalQuantity: 4, price: 69 },
    ],
  },
  {
    eventId: 102,
    title: 'Laneway Comedy Gala',
    types: [
      { ticketType: 'Standard', totalQuantity: 200, price: 45 },
      { ticketType: 'Front Table', totalQuantity: 20, price: 120 },
    ],
  },
];

// Anything that goes wrong below is a message for the person running this, not a stack trace.
process.on('uncaughtException', (e) => {
  console.error(`\n${e.message}`);
  process.exit(1);
});

const again = process.argv.includes('--again');

console.log(`Seeding demo data through ${GATEWAY_URL}`);
await awaitGatewayRoutes();
const admin = await loginAsAdmin();

// ---- is a round still running? ----------------------------------------------------------
const names = new Set(AUCTIONS.map((a) => a.name));
const existing = (await must('GET', '/api/auctions?page=0&size=100', { token: admin })).items;
const running = existing.filter((a) => names.has(a.eventName) && (a.status === 'ACTIVE' || a.status === 'PENDING'));
if (running.length && !again) {
  console.log(`\n${running.length} demo auction(s) are still open; nothing to do.`);
  console.log('Run with --again to start another round next to them.');
  process.exit(0);
}

// ---- accounts ---------------------------------------------------------------------------
const bidders = {};
for (const name of BIDDERS) {
  try {
    bidders[name] = await ensureUser(name, DEMO_PASSWORD);
  } catch (e) {
    console.error(`\nCould not set up demo user "${name}": ${e.message}`);
    console.error('If that name is taken by an account with another password, remove it or start from an empty database.');
    process.exit(1);
  }
}
console.log(`  users     ${BIDDERS.join(', ')}`);

// ---- ticket types -----------------------------------------------------------------------
async function ensureTicketType(eventId, type) {
  const listed = await must('GET', `/api/tickets/events/${eventId}`, { token: admin });
  const found = listed.find((s) => s.ticketType === type.ticketType);
  if (found) {
    return found;
  }
  return must('POST', '/api/admin/tickets', { token: admin, body: { eventId, ...type } });
}

for (const event of TICKET_EVENTS) {
  for (const type of event.types) {
    await ensureTicketType(event.eventId, type);
  }
  console.log(`  tickets   event ${event.eventId} (${event.title}): ${event.types.map((t) => `${t.ticketType} $${t.price}`).join(', ')}`);
}

// ---- auctions ---------------------------------------------------------------------------
// A new lot for every round: settlement hands the lot's one ticket to the winner, so the lot
// of an earlier round is spoken for. A ticket type name must be unique within its event.
async function createLot(spec) {
  const taken = (await must('GET', `/api/tickets/events/${spec.lotEvent}`, { token: admin })).map((s) => s.ticketType);
  let ticketType = spec.seat;
  for (let n = 2; taken.includes(ticketType); n++) {
    ticketType = `${spec.seat} (round ${n})`;
  }
  return must('POST', '/api/admin/tickets', {
    token: admin,
    body: { eventId: spec.lotEvent, ticketType, totalQuantity: 1, price: spec.startingPrice },
  });
}

const startAt = new Date(Date.now() + 3000);
const created = [];
for (const spec of AUCTIONS) {
  const lot = await createLot(spec);
  const auction = await must(
    'POST',
    '/api/admin/auctions',
    {
      token: admin,
      body: {
        eventName: spec.name,
        description: spec.description,
        ticketTypeId: lot.stockId,
        startingPrice: spec.startingPrice,
        startTime: localDateTime(startAt),
        endTime: localDateTime(new Date(startAt.getTime() + spec.endsIn)),
      },
    },
    201,
  );
  created.push({ spec, auction });
}

await eventually(
  'the new auctions to open',
  async () => {
    for (const { auction } of created) {
      const now = await must('GET', `/api/auctions/${auction.id}`, { token: admin });
      if (now.status !== 'ACTIVE') {
        throw new Error(`auction ${auction.id} is ${now.status}`);
      }
    }
    return true;
  },
  { timeoutMs: 20_000, intervalMs: 500 },
);

for (const { spec, auction } of created) {
  for (const [bidder, amount] of spec.bids) {
    const res = await call('POST', `/api/auctions/${auction.id}/bids`, {
      token: bidders[bidder].token,
      body: { amount },
    });
    if (res.status !== 201) {
      console.error(`\nBid of ${amount} by ${bidder} on auction ${auction.id} was refused: ${res.describe()}`);
      process.exit(1);
    }
  }
  const last = spec.bids.at(-1);
  const closes = spec.endsIn < HOUR ? `${spec.endsIn / MINUTE} min` : `${spec.endsIn / HOUR} h`;
  console.log(`  auction   #${auction.id} closes in ${closes}, ${spec.bids.length} bid(s), ${last[0]} leads at $${last[1]}: ${spec.name}`);
}

// Bids reach MySQL asynchronously; wait so the first page load already shows them.
await eventually(
  'the bids to be stored',
  async () => {
    for (const { spec, auction } of created) {
      const page = await must('GET', `/api/auctions/${auction.id}/bids`, { token: admin });
      if (page.total < spec.bids.length) {
        throw new Error(`auction ${auction.id} has ${page.total} of ${spec.bids.length} bids`);
      }
    }
    return true;
  },
  { timeoutMs: 30_000, intervalMs: 500 },
);

console.log(`
Done. With the frontend running (npm run dev in frontend/):
  home page        http://localhost:5173/
  closing soonest  http://localhost:5173/auctions/${created[0].auction.id}
  buy tickets      http://localhost:5173/tickets/101  and  /tickets/102
Sign in as ${BIDDERS.join(', ')} (password ${DEMO_PASSWORD}) to bid, or as the seeded admin to create more.`);
