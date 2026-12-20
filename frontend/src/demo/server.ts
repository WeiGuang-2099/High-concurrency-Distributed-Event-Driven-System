/**
 * The backend, played inside the browser tab for a demo build. It keeps lots, bids, ticket
 * stock, orders and notifications in memory, answers the calls the pages make (see
 * adapter.ts), and publishes to the same push destinations notification-service uses.
 *
 * Three scripted bidders keep the lots moving, and scripted buyers draw the ticket stock
 * down. Nothing here is the real system: it follows the real services' rules closely enough
 * to show the pages working, and it starts over on every reload.
 */
import { bidIncrement, nextBids } from '@/lib/auction';
import type {
  Auction,
  AuctionStatus,
  BidHistoryItem,
  CreateAuctionRequest,
  CreateOrderRequest,
  CreateTicketRequest,
  LoginRequest,
  LoginResponse,
  MybatisPage,
  Notification,
  Order,
  PageResponse,
  PayResponse,
  PlaceBidResponse,
  RegisterRequest,
  ReserveRequest,
  ReserveResponse,
  SpringPage,
  TicketStock,
  User,
} from '@/types';
import { demoPush } from './push';

const SECOND = 1000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;

/** A failed call: the HTTP status and the message the real service would put in the body. */
export class DemoError extends Error {
  constructor(
    public readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

/** LocalDateTime as the services write it: wall-clock time without a zone. */
function localIso(ms: number): string {
  const d = new Date(ms);
  const p = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

const money = (amount: number) => `$${amount.toFixed(2)}`;

/** A bid list never carries a full username; this is auction-service's masking. */
function maskUsername(username: string): string {
  if (!username) return 'anonymous';
  if (username.length <= 2) return '*'.repeat(username.length);
  if (username.length === 3) return `${username[0]}*${username[2]}`;
  return `${username[0]}***${username[username.length - 1]}`;
}

function between(min: number, max: number): number {
  return min + Math.random() * (max - min);
}

/* -------------------------------------------------------------------------- */
/* Users                                                                      */
/* -------------------------------------------------------------------------- */

interface DemoUser extends User {
  /** A person at the keyboard, as opposed to one of the scripted bidders. */
  human: boolean;
}

const started = Date.now();

const users = new Map<number, DemoUser>();
/** Visitors are numbered from here; the first one gets paddle 214. */
let nextUserId = 214;

function addUser(id: number, username: string, role: string, human: boolean): DemoUser {
  const user: DemoUser = {
    id,
    username,
    email: `${username}@example.com`,
    role,
    createdAt: localIso(started),
    human,
  };
  users.set(id, user);
  return user;
}

addUser(1, 'admin', 'ADMIN', true);
const SCRIPTED = [addUser(106, 'alice', 'USER', false), addUser(87, 'ben', 'USER', false), addUser(52, 'chloe', 'USER', false)];

function userByName(username: string): DemoUser | undefined {
  return [...users.values()].find((u) => u.username.toLowerCase() === username.toLowerCase());
}

function base64Url(value: object): string {
  const bytes = new TextEncoder().encode(JSON.stringify(value));
  let binary = '';
  bytes.forEach((b) => (binary += String.fromCharCode(b)));
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

/** Shaped like the gateway's JWT so lib/jwt can read it. It is not signed; nothing checks it. */
function tokenFor(user: DemoUser): string {
  const payload = {
    sub: String(user.id),
    username: user.username,
    roles: user.role,
    jti: `demo-${user.id}-${Date.now()}`,
    iss: 'demo',
    exp: Math.floor(Date.now() / 1000) + 24 * 3600,
  };
  return `${base64Url({ alg: 'none', typ: 'JWT' })}.${base64Url(payload)}.demo`;
}

/**
 * The user a request's Authorization header stands for. A token from before a reload names a
 * user this fresh state has never seen; that user is put back from the token's claims.
 */
export function userFromAuthorization(header: string): DemoUser | undefined {
  const token = header.replace(/^Bearer\s+/i, '');
  const part = token.split('.')[1];
  if (!part) return undefined;
  try {
    const json = decodeURIComponent(escape(atob(part.replace(/-/g, '+').replace(/_/g, '/'))));
    const claims = JSON.parse(json) as { sub: string; username: string; roles: string; exp: number };
    if (claims.exp * 1000 < Date.now()) return undefined;
    const id = Number(claims.sub);
    const known = users.get(id);
    if (known) return known;
    nextUserId = Math.max(nextUserId, id + 1);
    return addUser(id, claims.username, claims.roles, true);
  } catch {
    return undefined;
  }
}

export function login(request: LoginRequest): LoginResponse {
  const username = (request.username ?? '').trim();
  if (!username || !request.password) {
    throw new DemoError(400, 'Username and password are required');
  }
  const user = userByName(username) ?? addUser(nextUserId++, username, 'USER', true);
  return { token: tokenFor(user), tokenType: 'Bearer', expiresIn: 24 * 3600 };
}

export function register(request: RegisterRequest): User {
  if (userByName(request.username)) {
    throw new DemoError(409, 'That username is already taken');
  }
  const user = addUser(nextUserId++, request.username, 'USER', true);
  user.email = request.email;
  return publicUser(user);
}

export function publicUser(user: DemoUser): User {
  return { id: user.id, username: user.username, email: user.email, role: user.role, createdAt: user.createdAt };
}

/* -------------------------------------------------------------------------- */
/* Notifications                                                              */
/* -------------------------------------------------------------------------- */

const notifications: Notification[] = [];
let nextNotificationId = 1;

function notify(userId: number, type: string, title: string, content: string): void {
  // Only people read notifications; the scripted bidders do not.
  if (!users.get(userId)?.human) return;
  notifications.unshift({
    id: `n${nextNotificationId++}`,
    userId,
    type,
    title,
    content,
    read: false,
    createdAt: localIso(Date.now()),
  });
}

export function listNotifications(user: DemoUser, page: number, size: number): SpringPage<Notification> {
  const mine = notifications.filter((n) => n.userId === user.id);
  const content = mine.slice(page * size, page * size + size);
  const totalPages = Math.max(1, Math.ceil(mine.length / size));
  return {
    content,
    totalElements: mine.length,
    totalPages,
    size,
    number: page,
    first: page === 0,
    last: page >= totalPages - 1,
    empty: content.length === 0,
  };
}

export function markNotificationRead(user: DemoUser, id: string): Notification {
  const found = notifications.find((n) => n.id === id && n.userId === user.id);
  if (!found) throw new DemoError(404, 'Notification not found');
  found.read = true;
  return found;
}

/* -------------------------------------------------------------------------- */
/* Lots and bids                                                              */
/* -------------------------------------------------------------------------- */

interface Bid {
  bidderId: number;
  bidderUsername: string;
  amount: number;
  at: number;
}

interface Lot {
  id: number;
  eventName: string;
  description: string;
  startingPrice: number;
  startAt: number;
  endAt: number;
  status: AuctionStatus;
  /** Oldest first. */
  bids: Bid[];
  winnerId?: number;
  /** The scripted bidders drop out above this, so a visitor who keeps bidding wins. */
  ceiling: number;
}

type ScriptedBid = [name: 'alice' | 'ben' | 'chloe', amount: number];

const lots: Lot[] = [];

function addLot(
  id: number,
  eventName: string,
  description: string,
  startingPrice: number,
  startAt: number,
  endAt: number,
  status: AuctionStatus,
  scripted: ScriptedBid[] = [],
): Lot {
  // Spread the opening bids over the time the lot has been open, the last one a minute ago.
  const lastBidAt = Math.min(Date.now(), endAt) - MINUTE;
  const gap = scripted.length > 1 ? Math.min(11 * MINUTE, (lastBidAt - startAt) / scripted.length) : 0;
  const bids = scripted.map(([name, amount], i) => {
    const bidder = userByName(name)!;
    return {
      bidderId: bidder.id,
      bidderUsername: bidder.username,
      amount,
      at: Math.round(lastBidAt - gap * (scripted.length - 1 - i)),
    };
  });
  const lot: Lot = {
    id,
    eventName,
    description,
    startingPrice,
    startAt,
    endAt,
    status,
    bids,
    ceiling: Math.round(startingPrice * 1.9),
  };
  if (status === 'SETTLED' && bids.length > 0) {
    lot.winnerId = bids[bids.length - 1].bidderId;
  }
  lots.push(lot);
  return lot;
}

const opened = started - 3 * HOUR;

// The same lots scripts/seed-demo.mjs creates on a real stack, on the same clocks.
addLot(
  14,
  'Harbour Lights Festival: Front Row Pair, Saturday',
  'Two front-row places for the Saturday headline set on the main stage. Early entry from 5 pm through the east gate; wristbands are collected at the box office with photo ID.',
  180, opened, started + 4 * MINUTE, 'ACTIVE',
  [['alice', 185], ['ben', 195], ['chloe', 210], ['alice', 225], ['ben', 240]],
);
addLot(
  15,
  'Northside Derby: Halfway Line, Row 3',
  'One seat on the halfway line for the Northside derby, row 3 of the covered west stand. Kick-off 7:45 pm. The seat is next to the away dugout.',
  95, opened, started + 12 * MINUTE, 'ACTIVE',
  [['chloe', 100], ['alice', 108], ['chloe', 115], ['ben', 122]],
);
addLot(
  16,
  'City Philharmonic: Dress Circle Box for Four',
  'A private box in the dress circle for the season opener. Programme: Dvorak, Cello Concerto in B minor; Sibelius, Symphony No. 2. Interval drinks for four are included.',
  320, opened, started + 45 * MINUTE, 'ACTIVE',
  [['ben', 330], ['alice', 345], ['ben', 360]],
);
addLot(
  17,
  'Laneway Comedy Gala: Table for Two',
  'A reserved table for two, third from the stage, at the closing-night gala. Six acts and a late show. Doors 7 pm, over-18s only.',
  60, opened, started + 2 * HOUR, 'ACTIVE',
  [['alice', 64], ['chloe', 70]],
);
addLot(
  18,
  'Grand Prix Sunday: Pit Lane Walk Pass',
  'Race-day grandstand seat at turn 1, with access to the Sunday morning pit lane walk before the support races. One pass, not transferable after collection.',
  450, opened, started + 6 * HOUR, 'ACTIVE',
  [['chloe', 460], ['ben', 480], ['alice', 505], ['chloe', 530]],
);
addLot(
  19,
  'Midwinter Jazz Sessions: Opening Night',
  'Two seats at a front cabaret table for the opening night quartet set. The kitchen takes orders until 9 pm; the first set starts at 8:30.',
  75, opened, started + 24 * HOUR, 'ACTIVE',
  [['ben', 80]],
);
addLot(
  20,
  'State Theatre, The Tempest: Opening Night Stalls',
  'Centre stalls, row F, for the opening night of The Tempest. Running time 2 hours 40 minutes with one interval. A programme is included.',
  110, opened, started + 48 * HOUR, 'ACTIVE',
  [['alice', 115], ['ben', 121]],
);
// Lots in the states the home page does not list, to be opened by their address.
addLot(
  21,
  'Riverbank Cinema: Deckchair Pair, Closing Night',
  'Two deckchairs in the front section for the closing-night double bill. Gates open at sunset; blankets are provided.',
  40, started + 26 * HOUR, started + 50 * HOUR, 'PENDING',
);
addLot(
  12,
  'City Symphony, Mahler 2: Stalls Pair',
  'Two seats in the centre stalls for the Resurrection symphony, with the festival chorus. No interval.',
  70, started - 6 * HOUR, started - 2 * HOUR, 'SETTLED',
  [['ben', 74], ['chloe', 82], ['ben', 96.5]],
);
addLot(
  11,
  'Botanic Gardens Twilight Concert: Picnic Rug for Two',
  'A reserved rug by the lake stage for the twilight string quartet. Bring your own hamper.',
  55, started - 9 * HOUR, started - 5 * HOUR, 'EXPIRED',
);

let nextLotId = 22;

function topBid(lot: Lot): Bid | undefined {
  return lot.bids[lot.bids.length - 1];
}

function toAuction(lot: Lot): Auction {
  const top = topBid(lot);
  return {
    id: lot.id,
    eventName: lot.eventName,
    description: lot.description,
    startingPrice: lot.startingPrice,
    currentHighestBid: top?.amount,
    currentHighestBidderId: top?.bidderId,
    status: lot.status,
    startTime: localIso(lot.startAt),
    endTime: localIso(lot.endAt),
    winnerId: lot.winnerId,
    remainingSeconds: lot.status === 'ACTIVE' ? Math.max(0, Math.ceil((lot.endAt - Date.now()) / SECOND)) : 0,
  };
}

function lotById(id: number): Lot {
  const lot = lots.find((l) => l.id === id);
  if (!lot) throw new DemoError(404, 'Auction not found');
  return lot;
}

function pageOf<T>(all: T[], page: number, size: number): PageResponse<T> {
  return { items: all.slice(page * size, page * size + size), total: all.length, page, size };
}

/** Every lot whatever its status, newest first, as GET /api/auctions lists them. */
export function listAuctions(page: number, size: number): PageResponse<Auction> {
  const newestFirst = [...lots].sort((a, b) => b.id - a.id);
  return pageOf(newestFirst.map(toAuction), page, size);
}

export function getAuction(id: number): Auction {
  return toAuction(lotById(id));
}

export function listBids(id: number, page: number, size: number): PageResponse<BidHistoryItem> {
  const newestFirst = [...lotById(id).bids].reverse().map((b) => ({
    bidderId: b.bidderId,
    bidderUsername: maskUsername(b.bidderUsername),
    amount: b.amount,
    bidTime: new Date(b.at).toISOString(),
  }));
  return pageOf(newestFirst, page, size);
}

export function placeBid(user: DemoUser, id: number, amount: number): PlaceBidResponse {
  const lot = lotById(id);
  const now = Date.now();
  if (lot.status !== 'ACTIVE' || now >= lot.endAt) {
    throw new DemoError(400, 'This auction is not open for bidding');
  }
  const previous = topBid(lot);
  const toBeat = previous?.amount ?? lot.startingPrice;
  if (!(amount > toBeat)) {
    throw new DemoError(400, `A bid has to be higher than ${money(toBeat)}`);
  }

  lot.bids.push({ bidderId: user.id, bidderUsername: user.username, amount, at: now });

  // The real push carries the full username, unlike the masked bid list.
  demoPush.publish(`/topic/auction/${lot.id}`, {
    auctionId: lot.id,
    bidderName: user.username,
    amount,
    timestamp: new Date(now).toISOString(),
  });
  if (previous && previous.bidderId !== user.id) {
    demoPush.publish(`/topic/auction/${lot.id}/outbid`, {
      auctionId: lot.id,
      outbidUserId: previous.bidderId,
      outbidAmount: previous.amount,
      newBidderId: user.id,
      newAmount: amount,
    });
    notify(
      previous.bidderId,
      'OUTBID',
      'You have been outbid',
      `Your bid on auction ${lot.id} has been outbid. Your bid: ${previous.amount}, new bid: ${amount}`,
    );
  }

  return { auctionId: lot.id, bidderId: user.id, amount, bidTime: new Date(now).toISOString() };
}

export function createAuction(request: CreateAuctionRequest): Auction {
  const startAt = new Date(request.startTime).getTime();
  const endAt = new Date(request.endTime).getTime();
  if (!(endAt > startAt)) throw new DemoError(400, 'endTime must be after startTime');
  const lot = addLot(
    nextLotId++,
    request.eventName,
    request.description ?? '',
    request.startingPrice,
    startAt,
    endAt,
    startAt <= Date.now() ? 'ACTIVE' : 'PENDING',
  );
  return toAuction(lot);
}

/** Open what is due to open, and bring the hammer down on what has run out. */
function runClock(now: number): void {
  for (const lot of lots) {
    if (lot.status === 'PENDING' && now >= lot.startAt) {
      lot.status = 'ACTIVE';
    }
    if (lot.status !== 'ACTIVE' || now < lot.endAt) continue;

    const winning = topBid(lot);
    if (!winning) {
      lot.status = 'EXPIRED';
      demoPush.publish(`/topic/auction/${lot.id}/expired`, {
        auctionId: lot.id,
        reason: 'No bids were placed',
      });
      continue;
    }
    lot.status = 'SETTLED';
    lot.winnerId = winning.bidderId;
    // As in the real system, settling a lot creates the winner's order.
    addOrder(winning.bidderId, 'AUCTION', lot.id, winning.amount);
    notify(
      winning.bidderId,
      'AUCTION_SETTLED',
      'Auction Won',
      `Congratulations! You won auction ${lot.id} with a final amount of ${winning.amount.toFixed(2)}`,
    );
    demoPush.publish(`/topic/auction/${lot.id}/settled`, {
      auctionId: lot.id,
      winnerId: winning.bidderId,
      finalAmount: winning.amount,
    });
  }
}

/* ---------- scripted bidders ---------- */

/** They leave the last seconds of a lot alone, which is the visitor's chance to take it. */
const QUIET_BEFORE_HAMMER = 12 * SECOND;

let nextScriptedBidAt = started + 6 * SECOND;

/** Whose turn it is among the scripted bidders, as a place in SCRIPTED. */
let turn = 0;

function scriptedBid(now: number): void {
  if (now < nextScriptedBidAt) return;
  nextScriptedBidAt = now + between(5, 11) * SECOND;

  const open = lots.filter((l) => {
    const price = topBid(l)?.amount ?? l.startingPrice;
    return l.status === 'ACTIVE' && l.endAt - now > QUIET_BEFORE_HAMMER && price + bidIncrement(price) <= l.ceiling;
  });
  if (open.length === 0) return;

  // A lot a visitor is leading comes first: being outbid is the thing the demo is there to show.
  const led = open.filter((l) => {
    const top = topBid(l);
    return top && users.get(top.bidderId)?.human && now - top.at > 4 * SECOND;
  });
  // Otherwise the lot nearest its hammer, most of the time: that is where a room gets busy.
  const soonest = [...open].sort((a, b) => a.endAt - b.endAt)[0];
  const lot = led[0] ?? (Math.random() < 0.6 ? soonest : open[Math.floor(Math.random() * open.length)]);

  const price = topBid(lot)?.amount ?? lot.startingPrice;
  const leader = topBid(lot)?.bidderId;
  // The scripted bidders take turns, and one who already leads the lot is passed over. Which
  // lot is bid on, when and by how much stay random. Drawing the bidder at random as well made
  // code scanning report a guessable account identifier, for no difference a visitor can see.
  if (SCRIPTED[turn].id === leader) turn = (turn + 1) % SCRIPTED.length;
  const bidder = SCRIPTED[turn];
  turn = (turn + 1) % SCRIPTED.length;
  const steps = nextBids(price, 2);
  const amount = Math.random() < 0.75 || steps[1] > lot.ceiling ? steps[0] : steps[1];

  try {
    placeBid(bidder, lot.id, amount);
  } catch {
    // The lot closed between choosing it and bidding. Nothing to do.
  }
}

/* -------------------------------------------------------------------------- */
/* Tickets                                                                    */
/* -------------------------------------------------------------------------- */

const stocks: TicketStock[] = [];
let nextStockId = 1;

function addStock(eventId: number, ticketType: string, total: number, price: number, sold = 0, reserved = 0): TicketStock {
  const stock: TicketStock = {
    stockId: nextStockId++,
    eventId,
    ticketType,
    price,
    totalQuantity: total,
    availableQuantity: total - sold - reserved,
    reservedQuantity: reserved,
    soldQuantity: sold,
  };
  stocks.push(stock);
  return stock;
}

// The two events on general sale in scripts/seed-demo.mjs, some way into their sale.
addStock(101, 'General Admission', 500, 89, 212, 6);
addStock(101, 'VIP Lounge', 60, 249, 41, 2);
addStock(101, 'Early Bird', 4, 69, 3, 0);
addStock(102, 'Standard', 200, 45, 64, 3);
addStock(102, 'Front Table', 20, 120, 17, 1);

interface Reservation {
  id: number;
  userId: number;
  stock: TicketStock;
  quantity: number;
  /** Still holding stock: neither paid for nor given back. */
  held: boolean;
}

const reservations: Reservation[] = [];
let nextReservationId = 5001;

export function stockForEvent(eventId: number): TicketStock[] {
  return stocks.filter((s) => s.eventId === eventId).map((s) => ({ ...s }));
}

export function reserve(user: DemoUser, request: ReserveRequest): ReserveResponse {
  const stock = stocks.find((s) => s.eventId === request.eventId && s.ticketType === request.ticketType);
  if (!stock) throw new DemoError(404, 'Ticket type not found');
  if (!(request.quantity >= 1)) throw new DemoError(400, 'quantity must be at least 1');
  if (request.quantity > stock.availableQuantity) {
    throw new DemoError(409, `Only ${stock.availableQuantity} of these tickets are left`);
  }
  stock.availableQuantity -= request.quantity;
  stock.reservedQuantity += request.quantity;
  const reservation: Reservation = {
    id: nextReservationId++,
    userId: user.id,
    stock,
    quantity: request.quantity,
    held: true,
  };
  reservations.push(reservation);
  demoPush.publish(`/topic/ticket/${stock.eventId}/reserved`, {
    reservationId: reservation.id,
    ticketEventId: stock.eventId,
    ticketType: stock.ticketType,
    quantity: request.quantity,
    userId: user.id,
  });
  notify(
    user.id,
    'STOCK_RESERVED',
    'Ticket Reserved',
    `Your reservation for ${request.quantity} ${stock.ticketType} ticket(s) has been created. Reservation ID: ${reservation.id}`,
  );
  return {
    reservationId: reservation.id,
    eventId: stock.eventId,
    ticketType: stock.ticketType,
    quantity: request.quantity,
    expireAt: localIso(Date.now() + 15 * MINUTE),
  };
}

export function createTicketStock(request: CreateTicketRequest): TicketStock {
  return { ...addStock(request.eventId, request.ticketType, request.totalQuantity, request.price) };
}

/* ---------- scripted buyers ---------- */

let nextScriptedSaleAt = started + 4 * SECOND;

function scriptedSale(now: number): void {
  if (now < nextScriptedSaleAt) return;
  nextScriptedSaleAt = now + between(3, 8) * SECOND;

  // Small allocations are left for the visitor to buy the last of.
  const selling = stocks.filter((s) => s.totalQuantity >= 20 && s.availableQuantity > 3);
  if (selling.length === 0) return;
  const stock = selling[Math.floor(Math.random() * selling.length)];
  const quantity = 1 + Math.floor(Math.random() * 3);
  stock.availableQuantity -= quantity;
  stock.soldQuantity += quantity;
  demoPush.publish(`/topic/ticket/${stock.eventId}/reserved`, {
    reservationId: 0,
    ticketEventId: stock.eventId,
    ticketType: stock.ticketType,
    quantity,
    userId: 0,
  });
}

/* -------------------------------------------------------------------------- */
/* Orders                                                                     */
/* -------------------------------------------------------------------------- */

const orders: Order[] = [];
let nextOrderId = 1042;
let paymentAttempts = 0;

function addOrder(userId: number, type: string, referenceId: number, amount: number): Order {
  const order: Order = {
    id: nextOrderId++,
    userId,
    type,
    referenceId,
    amount,
    status: 'CREATED',
    createdAt: localIso(Date.now()),
  };
  orders.unshift(order);
  return order;
}

function orderOf(user: DemoUser, id: number): Order {
  const order = orders.find((o) => o.id === id && o.userId === user.id);
  if (!order) throw new DemoError(404, 'Order not found');
  return order;
}

export function createOrder(user: DemoUser, request: CreateOrderRequest): Order {
  const reservation = reservations.find((r) => r.id === request.reservationId && r.userId === user.id);
  if (!reservation) throw new DemoError(404, 'Reservation not found');
  return { ...addOrder(user.id, 'TICKET', reservation.id, request.amount) };
}

export function getOrder(user: DemoUser, id: number): Order {
  return { ...orderOf(user, id) };
}

export function listOrders(user: DemoUser, page: number, size: number): MybatisPage<Order> {
  const mine = orders.filter((o) => o.userId === user.id);
  return {
    records: mine.slice((page - 1) * size, page * size).map((o) => ({ ...o })),
    total: mine.length,
    size,
    current: page,
    pages: Math.ceil(mine.length / size),
  };
}

export function payOrder(user: DemoUser, id: number): PayResponse {
  const order = orderOf(user, id);
  if (order.status === 'COMPLETED' || order.status === 'PAID') {
    return { orderId: order.id, status: order.status, paymentStatus: 'SUCCESS', message: 'Order already completed' };
  }
  if (order.status !== 'CREATED') {
    throw new DemoError(400, 'This order can no longer be paid');
  }
  // The mock provider in order-service declines some payments at random. Here it is the
  // first attempt and every fourth after it, so a visitor meets the declined path once, early,
  // and is not held up by it again and again.
  if (paymentAttempts++ % 4 === 0) {
    return { orderId: order.id, status: 'CREATED', paymentStatus: 'FAILED', message: 'Payment failed, please retry' };
  }
  order.status = 'COMPLETED';
  order.paidAt = localIso(Date.now());
  if (order.type === 'TICKET') {
    const reservation = reservations.find((r) => r.id === order.referenceId);
    if (reservation?.held) {
      reservation.held = false;
      reservation.stock.reservedQuantity -= reservation.quantity;
      reservation.stock.soldQuantity += reservation.quantity;
      demoPush.publish('/topic/ticket/confirmed', { reservationId: reservation.id, userId: user.id });
    }
    notify(
      user.id,
      'STOCK_CONFIRMED',
      'Reservation Confirmed',
      `Your ticket reservation has been confirmed. Reservation ID: ${order.referenceId}`,
    );
  }
  return { orderId: order.id, status: order.status, paymentStatus: 'SUCCESS', message: 'Payment successful' };
}

export function cancelOrder(user: DemoUser, id: number): void {
  const order = orderOf(user, id);
  if (order.status !== 'CREATED') throw new DemoError(400, 'This order can no longer be cancelled');
  order.status = 'CANCELLED';
  const reservation = order.type === 'TICKET' ? reservations.find((r) => r.id === order.referenceId) : undefined;
  if (reservation?.held) {
    reservation.held = false;
    reservation.stock.reservedQuantity -= reservation.quantity;
    reservation.stock.availableQuantity += reservation.quantity;
    demoPush.publish(`/topic/ticket/${reservation.stock.eventId}/released`, {
      reservationId: reservation.id,
      ticketEventId: reservation.stock.eventId,
      ticketType: reservation.stock.ticketType,
      quantity: reservation.quantity,
    });
  }
}

/* -------------------------------------------------------------------------- */
/* The clock that drives all of the above                                     */
/* -------------------------------------------------------------------------- */

window.setInterval(() => {
  const now = Date.now();
  runClock(now);
  scriptedBid(now);
  scriptedSale(now);
}, SECOND);
