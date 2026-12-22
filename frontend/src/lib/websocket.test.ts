import { QueryObserver, environmentManager } from '@tanstack/react-query';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { queryClient } from '@/lib/queryClient';
import { wsManager } from '@/lib/websocket';

/**
 * The server end of the push connection. It accepts a connection, keeps the subscriptions made
 * on it and delivers to those. Like the simple broker of the notification-service, it keeps
 * nothing for a client that is away.
 */
const server = vi.hoisted(() => {
  const LATENCY_MS = 10;

  class Socket {
    readyState = 0;
    subscriptions = new Map<string, string>();
    onopen = () => {};
    onmessage = (_event: { data: string }) => {};
    onclose = (_event: { code: number }) => {};

    constructor() {
      server.attempts += 1;
      setTimeout(() => (server.up ? this.open() : this.end()), LATENCY_MS);
    }

    send(frame: string) {
      // sockjs-client drops what is sent on a closed connection without a word.
      if (this.readyState !== 1) return;
      const [command, ...headers] = frame.split('\n\n')[0].split('\n');
      const header = (name: string) =>
        headers.find((line) => line.startsWith(`${name}:`))?.slice(name.length + 1) ?? '';
      if (command === 'CONNECT') this.answer('CONNECTED\nversion:1.2\nheart-beat:0,0');
      if (command === 'SUBSCRIBE') this.subscriptions.set(header('id'), header('destination'));
      if (command === 'UNSUBSCRIBE') this.subscriptions.delete(header('id'));
      if (command === 'DISCONNECT') this.answer(`RECEIPT\nreceipt-id:${header('receipt')}`);
    }

    /** Closed by the client. The client hears of it only some time later. */
    close() {
      this.readyState = 2;
      setTimeout(() => this.end(), 10 * LATENCY_MS);
    }

    open() {
      this.readyState = 1;
      server.sockets.add(this);
      this.onopen();
    }

    end() {
      if (this.readyState === 3) return;
      this.readyState = 3;
      server.sockets.delete(this);
      this.onclose({ code: 1001 });
    }

    answer(head: string, body = '') {
      setTimeout(() => this.onmessage({ data: `${head}\n\n${body}\0` }), LATENCY_MS);
    }
  }

  const server = {
    Socket,
    up: true,
    attempts: 0,
    sockets: new Set<Socket>(),

    /** Goes down: every connection is closed and no new one is accepted. */
    goDown() {
      server.up = false;
      server.sockets.forEach((socket) => socket.end());
    },

    /** The destinations subscribed to right now, one entry for each subscription. */
    subscribed: () => [...server.sockets].flatMap((s) => [...s.subscriptions.values()]),

    push(destination: string, body: unknown) {
      server.sockets.forEach((socket) =>
        socket.subscriptions.forEach((subscribedTo, id) => {
          if (subscribedTo !== destination) return;
          const head = `MESSAGE\nsubscription:${id}\nmessage-id:1\ndestination:${destination}`;
          socket.answer(head, JSON.stringify(body));
        }),
      );
    },
  };
  return server;
});

vi.mock('sockjs-client', () => ({ default: server.Socket }));

const LOT = '/topic/auction/1';
const TICKETS = '/topic/ticket/7/reserved';

/** More than it takes to notice that the server is back: the client tries every 5 seconds. */
const UNTIL_RECONNECTED = 6_000;
const MINUTE = 60_000;

const wait = (ms = 100) => vi.advanceTimersByTimeAsync(ms);

async function signIn(token = 'token') {
  void wsManager.connect(token);
  await wait();
}

/** An open page: shows what `read` answers, the way useQuery does it. */
function show<T>(read: () => T) {
  const page = new QueryObserver<T>(queryClient, {
    queryKey: ['shown'],
    queryFn: async () => read(),
  });
  return { data: () => page.getCurrentResult().data, leave: page.subscribe(() => {}) };
}

/** What a token looks like to the client. Nothing here checks its signature. */
const tokenThatExpiresIn = (ms: number) =>
  `header.${btoa(JSON.stringify({ exp: (Date.now() + ms) / 1000 }))}.signature`;

beforeEach(() => {
  vi.useFakeTimers();
  // There is no window here, which TanStack Query takes for a server; it repeats no read there.
  environmentManager.setIsServer(() => false);
  server.up = true;
  server.attempts = 0;
});

afterEach(async () => {
  wsManager.deactivate();
  await wait(1_000);
  queryClient.clear();
  vi.useRealTimers();
});

test('an open page gets live updates again after the connection was lost', async () => {
  const onBid = vi.fn();
  wsManager.subscribe(LOT, onBid);
  await signIn();
  server.push(LOT, { amount: 11 });
  await wait();

  server.goDown();
  server.up = true;
  await wait(UNTIL_RECONNECTED);
  server.push(LOT, { amount: 12 });
  await wait();

  expect(onBid.mock.calls).toEqual([[{ amount: 11 }], [{ amount: 12 }]]);
});

test('a page left after a reconnect is unsubscribed from the new connection', async () => {
  const leave = wsManager.subscribe(LOT, vi.fn());
  await signIn();
  server.goDown();
  server.up = true;
  await wait(UNTIL_RECONNECTED);
  expect(server.subscribed()).toEqual([LOT]);

  leave();

  expect(server.subscribed()).toEqual([]);
});

test('a page opened during the outage is subscribed, one left during it is not', async () => {
  const leave = wsManager.subscribe(LOT, vi.fn());
  await signIn();
  server.goDown();
  leave();
  wsManager.subscribe(TICKETS, vi.fn());

  server.up = true;
  await wait(UNTIL_RECONNECTED);

  expect(server.subscribed()).toEqual([TICKETS]);
});

test('an open page reads again what it missed, once it is subscribed', async () => {
  let highest = 11;
  const subscribedWhenRead: string[][] = [];
  const page = show(() => {
    subscribedWhenRead.push(server.subscribed());
    return highest;
  });
  wsManager.subscribe(LOT, vi.fn());
  await signIn();

  server.goDown();
  highest = 12;
  server.up = true;
  await wait(UNTIL_RECONNECTED);

  expect(page.data()).toBe(12);
  // The other way round, a bid between the two would be missed again.
  expect(subscribedWhenRead).toEqual([[], [LOT]]);
});

test('it also reads again when the first connection took more than one attempt', async () => {
  let highest = 11;
  const page = show(() => highest);
  wsManager.subscribe(LOT, vi.fn());
  server.goDown();
  await signIn();

  highest = 12;
  server.up = true;
  await wait(UNTIL_RECONNECTED);

  expect(page.data()).toBe(12);
});

test('a page left during the outage is read anew when it is opened again', async () => {
  let highest = 11;
  const page = show(() => highest);
  const unsubscribe = wsManager.subscribe(LOT, vi.fn());
  await signIn();

  server.goDown();
  page.leave();
  unsubscribe();
  highest = 12;
  server.up = true;
  await wait(UNTIL_RECONNECTED);
  const reopened = show(() => highest);
  await wait();

  expect(reopened.data()).toBe(12);
});

test('nothing is read a second time when there was no outage', async () => {
  const read = vi.fn(() => 11);
  show(read);
  wsManager.subscribe(LOT, vi.fn());
  await signIn();
  await wait(MINUTE);

  expect(read).toHaveBeenCalledTimes(1);
});

test('a read that fails after the reconnect is repeated until it works', async () => {
  let serviceUp = true;
  let highest = 11;
  const page = show(() => {
    if (!serviceUp) throw new Error('503');
    return highest;
  });
  wsManager.subscribe(LOT, vi.fn());
  await signIn();

  // The push connection is back long before the service that the page reads from.
  server.goDown();
  serviceUp = false;
  highest = 12;
  server.up = true;
  await wait(5 * MINUTE);
  expect(page.data()).toBe(11);
  serviceUp = true;
  await wait(21_000);

  expect(page.data()).toBe(12);
});

test('a first read that fails is left to the page', async () => {
  const read = vi.fn(() => {
    throw new Error('404');
  });
  show(read);

  await wait(5 * MINUTE);

  expect(read).toHaveBeenCalledTimes(2); // the read and its one retry
});

test('it keeps trying to connect however long the outage is', async () => {
  const onBid = vi.fn();
  wsManager.subscribe(LOT, onBid);
  await signIn();

  server.goDown();
  await wait(60 * MINUTE);
  server.up = true;
  await wait(UNTIL_RECONNECTED);
  server.push(LOT, { amount: 12 });
  await wait();

  expect(onBid).toHaveBeenCalledWith({ amount: 12 });
});

test('an expired token ends the attempts, until the next sign-in', async () => {
  await signIn(tokenThatExpiresIn(10 * MINUTE));
  server.goDown();
  await wait(9 * MINUTE);
  expect(server.attempts).toBeGreaterThan(100);

  await wait(2 * MINUTE);
  const attempts = server.attempts;
  await wait(60 * MINUTE);
  expect(server.attempts).toBe(attempts);

  server.up = true;
  await signIn(tokenThatExpiresIn(10 * MINUTE));
  expect(server.sockets.size).toBe(1);
});

test('signing out ends the attempts', async () => {
  await signIn();
  server.goDown();
  await wait(UNTIL_RECONNECTED);
  expect(server.attempts).toBe(2);

  wsManager.deactivate();
  await wait(5 * MINUTE);

  expect(server.attempts).toBe(2);
});

test('the old connection closing late does not disturb the one of the next sign-in', async () => {
  wsManager.subscribe(LOT, vi.fn());
  await signIn();
  wsManager.deactivate();

  const leave = wsManager.subscribe(TICKETS, vi.fn());
  void wsManager.connect('another token');
  await wait(50);
  expect(server.sockets.size).toBe(2);
  await wait(1_000);
  expect(server.subscribed()).toEqual([TICKETS]);

  leave();

  expect(server.subscribed()).toEqual([]);
});
