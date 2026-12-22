import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactElement } from 'react';
import { renderToString } from 'react-dom/server';
import { Route, Routes } from 'react-router-dom';
import { StaticRouter } from 'react-router-dom/server';
import { expect, test, vi } from 'vitest';
import AuctionDetailPage from '@/pages/AuctionDetailPage';
import OrderPayPage from '@/pages/OrderPayPage';
import TicketPurchasePage from '@/pages/TicketPurchasePage';
import type { Auction, Order, TicketStock } from '@/types';

const topics = vi.hoisted(() => {
  // The auth store reads the stored token when it is loaded.
  vi.stubGlobal('localStorage', { getItem: () => null });
  return new Set<string | null>();
});
vi.mock('@/hooks/useStompSubscription', () => ({
  useStompSubscription: (topic: string | null) => topics.add(topic),
}));

const LOT: Auction = {
  id: 1,
  eventName: 'Front row',
  startingPrice: 10,
  currentHighestBid: 12,
  currentHighestBidderId: 2,
  status: 'ACTIVE',
  startTime: '2026-01-01T10:00:00',
  endTime: '2026-01-01T12:00:00',
  remainingSeconds: 600,
};
const STOCK: TicketStock = {
  stockId: 1,
  eventId: 7,
  ticketType: 'General',
  price: 10,
  totalQuantity: 5,
  availableQuantity: 5,
  reservedQuantity: 0,
  soldQuantity: 0,
};
const ORDER: Order = {
  id: 5,
  userId: 1,
  type: 'TICKET',
  referenceId: 1,
  amount: 20,
  status: 'CREATED',
  createdAt: '2026-01-01T10:00:00',
};

interface LivePage {
  name: string;
  path: string;
  at: string;
  page: ReactElement;
  queryKey: string[];
  data: unknown;
  shown: string;
  notice: string;
}

const PAGES: LivePage[] = [
  {
    name: 'lot',
    path: '/auctions/:id',
    at: '/auctions/1',
    page: <AuctionDetailPage />,
    queryKey: ['auction', '1'],
    data: LOT,
    shown: 'is the bid to beat',
    notice: 'could not be shown',
  },
  {
    name: 'ticket',
    path: '/tickets/:eventId',
    at: '/tickets/7',
    page: <TicketPurchasePage />,
    queryKey: ['tickets', '7'],
    data: [STOCK],
    shown: 'Tickets for event',
    notice: 'could not be loaded',
  },
  {
    name: 'order',
    path: '/orders/:id/pay',
    at: '/orders/5/pay',
    page: <OrderPayPage />,
    queryKey: ['order', '5'],
    data: ORDER,
    shown: 'Pay later, from My orders',
    notice: 'could not be shown',
  },
];

const newClient = () =>
  new QueryClient({ defaultOptions: { queries: { retry: false, retryOnMount: false } } });

/** The page as it looks after reading `queryKey` has failed, with or without an answer before. */
async function afterFailedRead(page: LivePage, answerBefore?: unknown) {
  const { queryKey } = page;
  const client = newClient();
  client.setQueryData(queryKey, answerBefore);
  const queryFn = () => Promise.reject(new Error('503'));
  await client.fetchQuery({ queryKey, queryFn }).catch(() => {});
  return render(page, client);
}

function render({ path, at, page }: Pick<LivePage, 'path' | 'at' | 'page'>, client = newClient()) {
  return renderToString(
    <QueryClientProvider client={client}>
      <StaticRouter location={at}>
        <Routes>
          <Route path={path} element={page} />
        </Routes>
      </StaticRouter>
    </QueryClientProvider>,
  );
}

test.each(PAGES)('the $name page stays when it could not be read again', async (page) => {
  const html = await afterFailedRead(page, page.data);

  expect(html).toContain(page.shown);
  expect(html).not.toContain(page.notice);
});

test.each(PAGES)('the $name page says so when it could not be read at all', async (page) => {
  const html = await afterFailedRead(page);

  expect(html).toContain(page.notice);
});

/** The topics the ticket page listens to at this address. */
function topicsAt(at: string) {
  topics.clear();
  render({ path: '/tickets/:eventId', at, page: <TicketPurchasePage /> });
  return [...topics];
}

test('the ticket page listens to its event', () => {
  expect(topicsAt('/tickets/7')).toEqual(['/topic/ticket/7/reserved', '/topic/ticket/7/released']);
});

// The server refuses a topic that is a pattern and ends the connection. A new connection would
// ask for it again, and so on.
test.each(['/tickets/*', '/tickets/{id}', '/tickets/7*'])('it listens to nothing at %s', (at) => {
  expect(topicsAt(at)).toEqual([null]);
});
