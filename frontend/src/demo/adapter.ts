/**
 * Axios adapter for a demo build: every request the pages make is answered by server.ts
 * instead of going to the network, in the same ApiResponse envelope the gateway returns.
 */
import { AxiosError, type AxiosResponse, type InternalAxiosRequestConfig } from 'axios';
import * as server from './server';

type Params = Record<string, unknown>;

interface Call {
  method: string;
  params: Params;
  body: Record<string, unknown>;
  authorization: string;
}

/** The signed-in caller, or the 401 the gateway would answer with. */
function caller(call: Call) {
  const user = server.userFromAuthorization(call.authorization);
  if (!user) throw new server.DemoError(401, 'Sign in to do this');
  return user;
}

function admin(call: Call) {
  const user = caller(call);
  if (!user.role.toUpperCase().includes('ADMIN')) throw new server.DemoError(403, 'Admins only');
  return user;
}

const num = (value: unknown, fallback: number) => (value == null || value === '' ? fallback : Number(value));

/**
 * One route per endpoint the frontend calls (see src/api). The first match answers. As at the
 * gateway, sign-in and registration are the only routes that answer without a token.
 */
const routes: Array<[method: string, path: RegExp, handle: (call: Call, ids: number[], raw: string[]) => unknown]> = [
  ['POST', /^\/api\/users\/login$/, (c) => server.login(c.body as never)],
  ['POST', /^\/api\/users\/register$/, (c) => server.register(c.body as never)],
  ['GET', /^\/api\/users\/me$/, (c) => server.publicUser(caller(c))],
  ['POST', /^\/api\/users\/logout$/, () => null],

  ['GET', /^\/api\/auctions$/, (c) => (caller(c), server.listAuctions(num(c.params.page, 0), num(c.params.size, 20)))],
  ['GET', /^\/api\/auctions\/(\d+)$/, (c, [id]) => (caller(c), server.getAuction(id))],
  ['GET', /^\/api\/auctions\/(\d+)\/bids$/, (c, [id]) => (caller(c), server.listBids(id, num(c.params.page, 0), num(c.params.size, 20)))],
  ['POST', /^\/api\/auctions\/(\d+)\/bids$/, (c, [id]) => server.placeBid(caller(c), id, Number(c.body.amount))],

  ['GET', /^\/api\/tickets\/events\/(\d+)$/, (c, [eventId]) => (caller(c), server.stockForEvent(eventId))],
  ['POST', /^\/api\/tickets\/reserve$/, (c) => server.reserve(caller(c), c.body as never)],

  ['POST', /^\/api\/orders$/, (c) => server.createOrder(caller(c), c.body as never)],
  ['GET', /^\/api\/orders$/, (c) => server.listOrders(caller(c), num(c.params.page, 1), num(c.params.size, 10))],
  ['GET', /^\/api\/orders\/(\d+)$/, (c, [id]) => server.getOrder(caller(c), id)],
  ['POST', /^\/api\/orders\/(\d+)\/pay$/, (c, [id]) => server.payOrder(caller(c), id)],
  ['POST', /^\/api\/orders\/(\d+)\/cancel$/, (c, [id]) => server.cancelOrder(caller(c), id)],

  ['GET', /^\/api\/notifications$/, (c) => server.listNotifications(caller(c), num(c.params.page, 0), num(c.params.size, 20))],
  ['PUT', /^\/api\/notifications\/([^/]+)\/read$/, (c, _ids, [id]) => server.markNotificationRead(caller(c), id)],

  ['POST', /^\/api\/admin\/auctions$/, (c) => (admin(c), server.createAuction(c.body as never))],
  ['POST', /^\/api\/admin\/tickets$/, (c) => (admin(c), server.createTicketStock(c.body as never))],
];

function answer(call: Call, path: string): unknown {
  for (const [method, pattern, handle] of routes) {
    if (method !== call.method) continue;
    const match = pattern.exec(path);
    if (match) {
      const raw = match.slice(1);
      return handle(call, raw.map(Number), raw);
    }
  }
  throw new server.DemoError(404, `The demo has no answer for ${call.method} ${path}`);
}

function respond(config: InternalAxiosRequestConfig, status: number, data: unknown): AxiosResponse {
  return { data, status, statusText: status === 200 ? 'OK' : 'Error', headers: {}, config };
}

export async function demoAdapter(config: InternalAxiosRequestConfig): Promise<AxiosResponse> {
  // A real call takes a moment; without one, busy states would never be seen.
  await new Promise((resolve) => window.setTimeout(resolve, 120 + Math.random() * 180));

  const path = (config.url ?? '').split('?')[0];
  // Axios has already serialised the body by the time an adapter sees it.
  const body = typeof config.data === 'string' && config.data ? JSON.parse(config.data) : (config.data ?? {});
  const call: Call = {
    method: (config.method ?? 'get').toUpperCase(),
    params: (config.params ?? {}) as Params,
    body,
    authorization: String(config.headers?.Authorization ?? ''),
  };

  try {
    return respond(config, 200, { code: 200, message: 'OK', data: answer(call, path) ?? null });
  } catch (error) {
    if (error instanceof server.DemoError) {
      const response = respond(config, error.status, {
        code: error.status,
        message: error.message,
        timestamp: new Date().toISOString(),
      });
      throw new AxiosError(error.message, AxiosError.ERR_BAD_REQUEST, config, null, response);
    }
    throw error;
  }
}
