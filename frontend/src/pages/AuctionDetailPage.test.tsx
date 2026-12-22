// @vitest-environment happy-dom
import { QueryClientProvider } from '@tanstack/react-query';
import { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { Link, MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { demoPush } from '@/demo/push';
import { queryClient } from '@/lib/queryClient';
import AuctionDetailPage from '@/pages/AuctionDetailPage';
import { useAuthStore } from '@/store/authStore';
import type { Auction, BidHistoryItem, User } from '@/types';

/**
 * The bids of an open lot, against a fake server.
 *
 * Two services handle an accepted bid, and neither waits for the other: one pushes it to the
 * page, the other writes the row that the bid list is read from. The fake server keeps the two
 * apart. `bid` accepts and pushes; only `write` puts bids into the list.
 */
interface Lot {
  /** Every accepted bid, highest first. */
  bids: BidHistoryItem[];
  /** Those that have been written. The list and the lot itself know no others. */
  written: BidHistoryItem[];
  /** How the lot ended, once it has. */
  result?: Pick<Auction, 'status' | 'winnerId' | 'currentHighestBid'>;
}

const server = {
  pushing: true,
  answerMs: 10,
  /** Whether the list can be read. */
  listUp: true,
  listReads: 0,
  lots: {} as Record<string, Lot>,
};

async function answer<T>(from: () => T): Promise<T> {
  const data = from();
  await new Promise((resolve) => setTimeout(resolve, server.answerMs));
  return data;
}

vi.mock('@/api/auction', () => ({
  getAuction: (id: string) =>
    answer<Auction>(() => {
      const { written, result } = server.lots[id];
      return {
        id: Number(id),
        eventName: `Lot ${id}`,
        startingPrice: 10,
        currentHighestBid: written[0]?.amount,
        currentHighestBidderId: written[0]?.bidderId,
        status: 'ACTIVE',
        startTime: '2026-01-01T10:00:00',
        endTime: '2026-01-02T10:00:00',
        remainingSeconds: result ? 0 : 24 * 3600,
        ...result,
      };
    }),
  listBids: (id: string, page: number, size: number) => {
    server.listReads += 1;
    return answer(() => {
      if (!server.listUp) throw new Error('503');
      const { written } = server.lots[id];
      return { items: written.slice(0, size), total: written.length, page, size };
    });
  },
  placeBid: (id: string, { amount }: { amount: number }) =>
    answer(() => ({ auctionId: Number(id), ...bid(ME, amount, id) })),
}));
// The push connection of the demo build: the same interface, without a network.
vi.mock('@/lib/websocket', () => ({ wsManager: demoPush }));

const user = (id: number, username: string): User => ({
  id,
  username,
  email: '',
  role: 'USER',
  createdAt: '',
});
const ME = user(7, 'me');
const BEN = user(5, 'ben');
const CHLOE = user(6, 'chloe');

function push(bidder: User, { amount, bidTime }: BidHistoryItem, lot = '1') {
  demoPush.publish(`/topic/auction/${lot}`, {
    auctionId: Number(lot),
    bidderName: bidder.username,
    amount,
    timestamp: bidTime,
  });
}

/** Accepts a bid: whoever watches the lot is told at once, the list does not have it yet. */
function bid(bidder: User, amount: number, lot = '1'): BidHistoryItem {
  const accepted = {
    bidderId: bidder.id,
    bidderUsername: '***',
    amount,
    bidTime: new Date().toISOString(),
  };
  server.lots[lot].bids.push(accepted);
  server.lots[lot].bids.sort((a, b) => b.amount - a.amount);
  if (server.pushing) push(bidder, accepted, lot);
  return accepted;
}

/** The list catches up with the bids, or with those up to an amount. */
function write(upTo = Infinity, lot = '1') {
  server.lots[lot].written = server.lots[lot].bids.filter(({ amount }) => amount <= upTo);
}

function close(result: NonNullable<Lot['result']>) {
  server.lots[1].result = result;
  demoPush.publish(`/topic/auction/1/${result.status.toLowerCase()}`, {
    auctionId: 1,
    winnerId: result.winnerId,
    finalAmount: result.currentHighestBid,
  });
}

let screen: HTMLElement;
let root: Root;

/**
 * Lets time pass, one timer after the other, so that React has drawn what a timer changed
 * before the next one fires.
 */
async function wait(ms: number) {
  let over = false;
  setTimeout(() => (over = true), ms);
  while (!over) {
    await act(async () => {
      await vi.advanceTimersToNextTimerAsync();
    });
  }
}

/** Time for one read to be answered, and too little for the page to ask again by itself. */
const ONE_READ = 40;
const SECOND = 1000;
const MINUTE = 60 * SECOND;

/** Follows a link to an address. */
async function goTo(address: string) {
  const link = screen.querySelector<HTMLElement>(`nav a[href="${address}"]`)!;
  await act(async () => link.click());
  await wait(ONE_READ);
}

async function press(label: string) {
  const buttons = [...screen.querySelectorAll('button')];
  await act(async () => buttons.find((button) => button.textContent === label)!.click());
}

/** The bids on the ladder from the top down, each with its paddle if it has one. */
const ladder = () =>
  [...screen.querySelectorAll('.rung:not(.rung--open, .rung--base)')].map((rung) =>
    [...rung.children]
      .slice(0, 2)
      .map((cell) => cell.textContent)
      .join(' ')
      .trim(),
  );

/** Where the page says the viewer stands. */
const standing = () => screen.querySelector('.side h2')?.textContent;

beforeEach(async () => {
  vi.useFakeTimers();
  vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', true);
  void demoPush.connect('token');
  useAuthStore.setState({ user: ME });
  Object.assign(server, {
    pushing: true,
    answerMs: 10,
    listUp: true,
    listReads: 0,
    lots: { 1: { bids: [], written: [] }, 2: { bids: [], written: [] } },
  });

  screen = document.body.appendChild(document.createElement('div'));
  root = createRoot(screen);
  await act(async () =>
    root.render(
      <QueryClientProvider client={queryClient}>
        <MemoryRouter>
          <nav>
            <Link to="/" />
            <Link to="/auctions/1" />
            <Link to="/auctions/2" />
            <Link to="/auctions/3" />
          </nav>
          <Routes>
            <Route path="/" element={null} />
            <Route path="/auctions/:id" element={<AuctionDetailPage />} />
          </Routes>
        </MemoryRouter>
      </QueryClientProvider>,
    ),
  );
});

afterEach(async () => {
  await act(async () => root.unmount());
  screen.remove();
  queryClient.clear();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

test('a pushed bid gets its paddle once the list has it', async () => {
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');

  bid(CHLOE, 12);
  await wait(ONE_READ);
  expect(ladder()).toEqual(['$12.00', '$11.00 Paddle 5']);

  write();
  await wait(SECOND / 10);
  expect(ladder()).toEqual(['$12.00 Paddle 6', '$11.00 Paddle 5']);
});

test('a pushed bid stays on top when the next list has other news but not that bid', async () => {
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');
  bid(CHLOE, 12);
  await wait(ONE_READ);

  write(12);
  bid(BEN, 13);
  await wait(ONE_READ);
  expect(ladder()).toEqual(['$13.00', '$12.00 Paddle 6', '$11.00 Paddle 5']);
  expect(standing()).toBe('$13.00 is the bid to beat');

  write();
  await wait(SECOND);
  expect(ladder()).toEqual(['$13.00 Paddle 5', '$12.00 Paddle 6', '$11.00 Paddle 5']);
});

test.each([
  ['with', true],
  ['without', false],
])('your own bid stays on top while the list does not have it, %s a push', async (_, pushing) => {
  server.pushing = pushing;
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');

  await press('Bid $12');
  bid(BEN, 11.5);
  write(11.5);
  await wait(ONE_READ);

  expect(ladder()).toEqual(['$12.00 Paddle 7, that is you', '$11.50 Paddle 5', '$11.00 Paddle 5']);
  expect(standing()).toBe('You hold the highest bid');
});

test('your own bid is shown once, also when its push comes after the list has it', async () => {
  server.pushing = false;
  await goTo('/auctions/1');
  await press('Bid $11');
  await wait(ONE_READ);
  write();
  await wait(SECOND);

  server.answerMs = SECOND;
  push(ME, server.lots[1].bids[0]);
  await wait(ONE_READ);

  expect(ladder()).toEqual(['$11.00 Paddle 7, that is you']);
});

test('bids that are pushed in the wrong order each get their place', async () => {
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');

  bid(BEN, 13);
  bid(CHLOE, 12);
  await wait(ONE_READ);

  expect(ladder()).toEqual(['$13.00', '$12.00', '$11.00 Paddle 5']);
});

test('the highest bid is on top, also when a lower one was written after it', async () => {
  await goTo('/auctions/1');

  // The list has the bid that was written last first. That is a lower one when its event had
  // to be sent again.
  server.lots[1].written = [bid(CHLOE, 12), bid(BEN, 13)];
  await wait(SECOND);

  expect(ladder()).toEqual(['$13.00 Paddle 5', '$12.00 Paddle 6']);
});

test('the bids that are not shown are counted right while the list is behind', async () => {
  for (let amount = 11; amount <= 35; amount++) bid(BEN, amount);
  write();
  await goTo('/auctions/1');
  expect(ladder().slice(-1)).toEqual(['5 earlier bids']);

  bid(CHLOE, 36);
  await wait(ONE_READ);

  expect(ladder().slice(0, 2)).toEqual(['$36.00', '$35.00 Paddle 5']);
  expect(ladder().slice(-1)).toEqual(['5 earlier bids']);
});

test('once the list has caught up it is shown as it is, however many bids it lacked', async () => {
  await goTo('/auctions/1');
  for (let amount = 11; amount <= 40; amount++) bid(BEN, amount);
  await wait(ONE_READ);
  expect(ladder()).toHaveLength(30);

  write();
  await wait(SECOND);

  // The list ends after 20 bids.
  expect(ladder().slice(-2)).toEqual(['$21.00 Paddle 5', '10 earlier bids']);
});

test('the page asks no more once the list has the bid', async () => {
  await goTo('/auctions/1');
  bid(CHLOE, 12);
  write();
  await wait(ONE_READ);
  expect(ladder()).toEqual(['$12.00 Paddle 6']);
  await wait(MINUTE);
  expect(server.listReads).toBe(2); // when it was opened and after the push

  bid(BEN, 13);
  await wait(ONE_READ);
  write();
  await wait(MINUTE);
  expect(server.listReads).toBe(4); // after the push and once more
});

test('an answer that takes long is waited for, not asked for again', async () => {
  await goTo('/auctions/1');
  server.answerMs = SECOND;

  bid(CHLOE, 12);
  write();
  await wait(MINUTE);

  expect(ladder()).toEqual(['$12.00 Paddle 6']);
  expect(server.listReads).toBe(2);
});

test('bids get their paddles also while more come in faster than answers', async () => {
  await goTo('/auctions/1');
  server.answerMs = 1.5 * SECOND;

  for (let amount = 11; amount <= 15; amount++) {
    bid(BEN, amount);
    write();
    await wait(SECOND);
  }

  expect(ladder().slice(-2)).toEqual(['$12.00 Paddle 5', '$11.00 Paddle 5']);
});

test('a list that is far behind is not read over and over for every new bid', async () => {
  await goTo('/auctions/1');
  server.listReads = 0;

  for (let amount = 11; amount <= 70; amount++) {
    bid(BEN, amount);
    await wait(SECOND);
  }

  expect(server.listReads).toBeLessThan(70); // once after each of the 60, and a few times at first
});

test('it gives up on a bid that never gets into the list, but keeps showing it', async () => {
  await goTo('/auctions/1');
  bid(CHLOE, 12);
  await wait(10 * MINUTE);
  const { listReads } = server;
  expect(listReads).toBeLessThan(30);

  await wait(10 * MINUTE);

  expect(server.listReads).toBe(listReads);
  expect(ladder()).toEqual(['$12.00']);
});

test('after it gave up, the next bid makes it ask again', async () => {
  await goTo('/auctions/1');
  bid(CHLOE, 12);
  await wait(10 * MINUTE);

  bid(BEN, 13);
  await wait(ONE_READ);
  write();
  await wait(MINUTE / 2);

  expect(ladder()).toEqual(['$13.00 Paddle 5', '$12.00 Paddle 6']);
});

test('while the list cannot be read it is tried now and then', async () => {
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');
  server.listUp = false;
  bid(CHLOE, 12);
  await wait(MINUTE);
  expect(server.listReads).toBeLessThan(10); // every 20 seconds, each time with one retry
  expect(ladder()).toEqual(['$12.00', '$11.00 Paddle 5']);

  server.listUp = true;
  write();
  await wait(MINUTE / 2);

  expect(ladder()).toEqual(['$12.00 Paddle 6', '$11.00 Paddle 5']);
});

test('a list that could not be read when the page was opened comes later', async () => {
  bid(BEN, 11);
  write();
  server.listUp = false;
  await goTo('/auctions/1');
  await wait(MINUTE);
  expect(standing()).toBe('$11.00 is the bid to beat');
  expect(ladder()).toEqual([]);

  server.listUp = true;
  await wait(MINUTE / 2);

  expect(ladder()).toEqual(['$11.00 Paddle 5']);
});

test('the bids on a lot that does not exist are not asked for again', async () => {
  await goTo('/auctions/3');
  await wait(MINUTE);

  expect(screen.textContent).toContain('Lot 3 could not be shown');
  expect(server.listReads).toBe(2); // once, with one retry
});

test('a page that is opened again still has the bid that the list does not have', async () => {
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');
  bid(CHLOE, 12);
  await wait(ONE_READ);

  await goTo('/');
  await goTo('/auctions/1');
  expect(ladder()).toEqual(['$12.00', '$11.00 Paddle 5']);

  write();
  await wait(SECOND);
  expect(ladder()).toEqual(['$12.00 Paddle 6', '$11.00 Paddle 5']);
});

test('a page that is opened again right away has the bids that came in meanwhile', async () => {
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');

  await goTo('/');
  bid(CHLOE, 12);
  write();
  await wait(ONE_READ); // the push comes and nobody is there
  await goTo('/auctions/1');

  expect(ladder()).toEqual(['$12.00 Paddle 6', '$11.00 Paddle 5']);
});

test('a bid answered after you went on to the next lot shows on its own lot only', async () => {
  bid(BEN, 11);
  write();
  bid(BEN, 10.5, '2');
  write(Infinity, '2');
  await goTo('/auctions/1');

  await press('Bid $12');
  await goTo('/auctions/2');
  expect(ladder()).toEqual(['$10.50 Paddle 5']);

  await goTo('/auctions/1');
  expect(ladder()).toEqual(['$12.00 Paddle 7, that is you', '$11.00 Paddle 5']);
});

test('the winning bid stays when the lot closes before the list has it', async () => {
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');
  bid(CHLOE, 12);
  close({ status: 'SETTLED', winnerId: CHLOE.id, currentHighestBid: 12 });
  await wait(ONE_READ);
  expect(ladder()).toEqual(['$12.00', '$11.00 Paddle 5']);
  expect(standing()).toBe('Sold to paddle 6 for $12.00');

  write();
  await wait(SECOND);

  expect(ladder()).toEqual(['$12.00 Paddle 6', '$11.00 Paddle 5']);
});

test.each([
  ['SETTLING', 'The hammer is falling'],
  ['SETTLED', 'Sold to paddle 5 for $11.00'],
] as const)('a lot that is %s shows no higher bid than its last', async (status, says) => {
  bid(BEN, 11);
  write();
  await goTo('/auctions/1');

  server.lots[1].result = { status, winnerId: BEN.id, currentHighestBid: 11 };
  bid(CHLOE, 12);
  await wait(ONE_READ);

  expect(ladder()).toEqual(['$11.00 Paddle 5']);
  expect(standing()).toBe(says);
});

test('a lot that closed without a sale shows no bid the page was told of', async () => {
  await goTo('/auctions/1');
  bid(CHLOE, 12);
  close({ status: 'EXPIRED' });
  await wait(ONE_READ);

  expect(ladder()).toEqual([]);
  expect(standing()).toBe('Passed in');
});

test('a bid that the list has had goes when the list no longer has it', async () => {
  await goTo('/auctions/1');
  bid(CHLOE, 12);
  write();
  await wait(SECOND);
  expect(ladder()).toEqual(['$12.00 Paddle 6']);

  server.lots[1] = { bids: [], written: [] };
  void queryClient.invalidateQueries(); // as after a reconnect
  await wait(ONE_READ);

  expect(ladder()).toEqual([]);
});
