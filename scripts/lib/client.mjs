// Shared helpers for the scripts in this folder. No dependencies: Node 18+ built-ins only.

import { randomUUID } from 'node:crypto';

if (typeof fetch !== 'function') {
  console.error('These scripts need Node 18 or newer (global fetch).');
  process.exit(2);
}

export const GATEWAY_URL = (process.env.GATEWAY_URL || 'http://localhost:8080').replace(/\/+$/, '');

// The admin account seeded by deploy/mysql/init/01-user-db.sql for local development.
const ADMIN_USERNAME = process.env.ADMIN_USERNAME || 'admin';
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || 'admin123';

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * One request through the gateway. Never throws on an HTTP error status: the caller decides
 * what it expected. Returns the HTTP status and the unwrapped ApiResponse envelope.
 */
export async function call(method, path, { token, body } = {}) {
  let res;
  try {
    res = await fetch(GATEWAY_URL + path, {
      method,
      headers: {
        ...(body === undefined ? {} : { 'Content-Type': 'application/json' }),
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (e) {
    throw new Error(`${method} ${path}: no answer from ${GATEWAY_URL} (${e.cause?.code || e.message})`);
  }
  const text = await res.text();
  let envelope = null;
  try {
    envelope = JSON.parse(text);
  } catch {
    // Not JSON: a gateway error page or an empty body.
  }
  return {
    status: res.status,
    data: envelope?.data,
    message: envelope?.message ?? text.slice(0, 200),
    describe: () => `${method} ${path} -> ${res.status} ${envelope?.message ?? text.slice(0, 200)}`,
  };
}

/** A request that must succeed; returns the payload. */
export async function must(method, path, options = {}, expectedStatus = 200) {
  const res = await call(method, path, options);
  if (res.status !== expectedStatus) {
    throw new Error(`expected ${expectedStatus}, got: ${res.describe()}`);
  }
  return res.data;
}

export function expect(condition, message) {
  if (!condition) {
    throw new Error(message);
  }
}

/**
 * Poll until probe() returns a truthy value, or fail after timeoutMs with the last thing
 * that was seen. Everything behind the write paths is asynchronous (Redis stream, Kafka,
 * a one-second scheduler), so results are waited for, never assumed.
 */
export async function eventually(what, probe, { timeoutMs = 10_000, intervalMs = 250 } = {}) {
  const deadline = Date.now() + timeoutMs;
  let last;
  for (;;) {
    try {
      last = await probe();
      if (last) {
        return last;
      }
    } catch (e) {
      last = e.message;
    }
    if (Date.now() >= deadline) {
      const seen = typeof last === 'string' ? last : JSON.stringify(last);
      throw new Error(`${what}: not within ${timeoutMs / 1000}s (last seen: ${seen})`);
    }
    await sleep(intervalMs);
  }
}

/** Amounts come back as JSON numbers; compare them in cents. */
export const cents = (amount) => Math.round(Number(amount) * 100);

/**
 * The auction API takes date-times without a zone and the services read them in their own
 * JVM's zone, exactly as the SPA sends the browser's local time. So this formats local time:
 * run the scripts on the machine the services run on, or with TZ set to the services' zone.
 */
export function localDateTime(date) {
  const p = (n) => String(n).padStart(2, '0');
  return (
    `${date.getFullYear()}-${p(date.getMonth() + 1)}-${p(date.getDate())}` +
    `T${p(date.getHours())}:${p(date.getMinutes())}:${p(date.getSeconds())}`
  );
}

export async function login(username, password) {
  const data = await must('POST', '/api/users/login', { body: { username, password } });
  expect(data?.token, `login as ${username} returned no token`);
  return data.token;
}

const NOT_ROUTED_YET = new Set([502, 503, 504]);

/**
 * Waits until the gateway routes to every service these scripts use.
 *
 * A stack that has only just started answers 503 for up to a minute: the services are up and
 * registered, but the gateway has not fetched their addresses from the registry yet. Without
 * this wait, a run started right after the services would report that as a failed first step.
 * Only "not routed yet" is waited for. Nothing listening at GATEWAY_URL, or a refused admin
 * login, is thrown at once.
 */
export async function awaitGatewayRoutes({ timeoutMs = 120_000, intervalMs = 2000 } = {}) {
  const probes = ['/api/auctions/hot', '/api/tickets/events/0', '/api/orders', '/api/notifications'];
  const deadline = Date.now() + timeoutMs;
  let announced = false;
  for (;;) {
    let waitingFor = null;
    const loginRes = await call('POST', '/api/users/login', {
      body: { username: ADMIN_USERNAME, password: ADMIN_PASSWORD },
    });
    if (NOT_ROUTED_YET.has(loginRes.status)) {
      waitingFor = '/api/users';
    } else if (loginRes.status === 200 && loginRes.data?.token) {
      for (const path of probes) {
        const res = await call('GET', path, { token: loginRes.data.token });
        if (NOT_ROUTED_YET.has(res.status)) {
          waitingFor = path;
          break;
        }
      }
    }
    // Any other login answer is left for loginAsAdmin to report with its own message.
    if (!waitingFor) {
      return;
    }
    if (Date.now() >= deadline) {
      throw new Error(
        `the gateway at ${GATEWAY_URL} still answers "unavailable" for ${waitingFor} after ` +
          `${Math.round(timeoutMs / 1000)}s. Is that service running and registered?`,
      );
    }
    if (!announced) {
      console.log(`Waiting for the gateway to route to every service (${waitingFor} is not there yet)...`);
      announced = true;
    }
    await sleep(intervalMs);
  }
}

export async function loginAsAdmin() {
  const res = await call('POST', '/api/users/login', {
    body: { username: ADMIN_USERNAME, password: ADMIN_PASSWORD },
  });
  if (res.status !== 200 || !res.data?.token) {
    throw new Error(
      `admin login failed (${res.describe()}). The scripts use the admin seeded by ` +
        'deploy/mysql/init/01-user-db.sql; set ADMIN_USERNAME / ADMIN_PASSWORD for another one.',
    );
  }
  return res.data.token;
}

/** Register a user if the name is free, then log in. Returns { id, username, token }. */
export async function ensureUser(username, password = randomUUID()) {
  const res = await call('POST', '/api/users/register', {
    body: { username, email: `${username}@example.test`, password },
  });
  if (res.status !== 201 && res.status !== 409) {
    throw new Error(`could not register ${username}: ${res.describe()}`);
  }
  const token = await login(username, password);
  const me = await must('GET', '/api/users/me', { token });
  return { id: me.id, username, token };
}

/**
 * Pay an order. The mock payment provider declines about one payment in twenty and puts
 * the order back to CREATED, which is the documented "please retry" case, so a decline is
 * retried; anything else is a failure.
 */
export async function payOrder(token, orderId, { attempts = 6 } = {}) {
  let declines = 0;
  for (let i = 0; i < attempts; i++) {
    const pay = await must('POST', `/api/orders/${orderId}/pay`, { token });
    if (pay.paymentStatus === 'SUCCESS') {
      return { ...pay, declines };
    }
    expect(
      pay.paymentStatus === 'FAILED' && pay.status === 'CREATED',
      `unexpected payment result: ${JSON.stringify(pay)}`,
    );
    declines++;
  }
  throw new Error(`payment declined ${attempts} times in a row`);
}

/**
 * A minimal STOMP-over-SockJS client on the raw WebSocket transport, enough to subscribe
 * and collect what is pushed. Needs the global WebSocket that Node has from version 22.
 */
export class PushSession {
  static supported = typeof WebSocket === 'function';

  #ws;
  #messages = [];
  #waiters = [];

  static async open(token) {
    const session = new PushSession();
    const server = String(Math.floor(Math.random() * 1000)).padStart(3, '0');
    const id = randomUUID().replace(/-/g, '').slice(0, 12);
    const url = `${GATEWAY_URL.replace(/^http/, 'ws')}/ws/notifications/${server}/${id}/websocket`;

    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`no STOMP CONNECTED from ${url} within 8s`)), 8000);
      const fail = (reason) => {
        clearTimeout(timer);
        reject(new Error(`push connection to ${url} failed: ${reason}`));
      };
      const ws = new WebSocket(url);
      session.#ws = ws;
      ws.addEventListener('error', () => fail('socket error'));
      ws.addEventListener('close', (e) => fail(`closed (${e.code})`));
      ws.addEventListener('message', (event) => {
        const data = String(event.data);
        if (data === 'o') {
          // SockJS open frame: now speak STOMP.
          session.#send('CONNECT', {
            'accept-version': '1.2',
            'heart-beat': '0,0',
            Authorization: `Bearer ${token}`,
          });
          return;
        }
        if (data[0] !== 'a') {
          return; // heartbeat or close frame
        }
        for (const raw of JSON.parse(data.slice(1))) {
          const frame = parseFrame(raw);
          if (frame.command === 'CONNECTED') {
            clearTimeout(timer);
            resolve();
          } else if (frame.command === 'ERROR') {
            fail(frame.headers.message || frame.body);
          } else if (frame.command === 'MESSAGE') {
            let body = frame.body;
            try {
              body = JSON.parse(frame.body);
            } catch {
              // keep the raw text
            }
            session.#messages.push({ destination: frame.headers.destination, body });
            session.#waiters.forEach((wake) => wake());
          }
        }
      });
    });
    return session;
  }

  #send(command, headers, body = '') {
    const head = Object.entries(headers).map(([k, v]) => `${k}:${v}`).join('\n');
    this.#ws.send(JSON.stringify([`${command}\n${head}\n\n${body}\u0000`]));
  }

  async subscribe(destination) {
    this.#send('SUBSCRIBE', { id: `sub-${randomUUID().slice(0, 8)}`, destination });
    // The simple broker sends no receipt; give the frame a moment to be registered.
    await sleep(300);
  }

  /** Messages received so far on a destination. */
  received(destination) {
    return this.#messages.filter((m) => m.destination === destination).map((m) => m.body);
  }

  close() {
    try {
      this.#ws.close();
    } catch {
      // already closed
    }
  }
}

function parseFrame(raw) {
  const text = raw.replace(/\u0000$/, '');
  const split = text.indexOf('\n\n');
  const [command, ...headerLines] = text.slice(0, split).split('\n');
  const headers = {};
  for (const line of headerLines) {
    const colon = line.indexOf(':');
    headers[line.slice(0, colon)] = line.slice(colon + 1);
  }
  return { command, headers, body: text.slice(split + 2) };
}

/**
 * Runs named steps and reports them. A failed step fails the run and skips the rest of its
 * journey, since later steps build on it. A step marked knownGap is a guarantee the README
 * lists as not holding yet: it is checked anyway, a failure is reported as an open gap and
 * does not fail the run, and a pass does fail the run, so the marker cannot outlive the gap.
 */
export class Report {
  #failed = 0;
  #gaps = 0;
  #blocked = false;

  journey(title) {
    this.#blocked = false;
    console.log(`\n${title}`);
  }

  async step(name, fn, { knownGap } = {}) {
    if (this.#blocked) {
      console.log(`  skip  ${name}`);
      return undefined;
    }
    try {
      const value = await fn();
      if (knownGap) {
        this.#failed++;
        console.log(`  FAIL  ${name}`);
        console.log(`        listed as a known gap but it now holds: remove the knownGap marker (${knownGap})`);
        return value;
      }
      console.log(`  ok    ${name}`);
      return value;
    } catch (e) {
      if (knownGap) {
        this.#gaps++;
        console.log(`  gap   ${name}`);
        console.log(`        known gap, still open: ${knownGap}`);
        console.log(`        observed: ${e.message}`);
        return undefined;
      }
      this.#failed++;
      this.#blocked = true;
      console.log(`  FAIL  ${name}`);
      console.log(`        ${e.message}`);
      return undefined;
    }
  }

  note(text) {
    console.log(`  note  ${text}`);
  }

  finish() {
    const gaps = this.#gaps ? `, ${this.#gaps} known gap(s) still open` : '';
    if (this.#failed) {
      console.log(`\nFAILED: ${this.#failed} step(s) failed${gaps}.`);
      return 1;
    }
    console.log(`\nPASSED${gaps}.`);
    return 0;
  }
}
