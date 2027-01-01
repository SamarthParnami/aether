import { readFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { format, inspect } from 'node:util';

import type { ClientOptions } from '@aether-rt/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { checksum } from './aether.js';
import { Aether, AetherError, type TokenRequest, type Ttl } from './index.js';

/** Made while the test runs, like every secret here: this repo is public. */
function newSecret(): string {
  const letters = Array.from({ length: 43 }, () => 'aZ09bY18'[Math.floor(Math.random() * 8)]);
  const body = `aether_sk_${letters.join('')}`;
  return body + checksum(body);
}

interface Call {
  method: string | undefined;
  path: string | undefined;
  authorization: string | undefined;
  body: unknown;
}

/** Stands in for Aether's token address. `answer` is what it says next; the last one is repeated. */
class FakeAether {
  calls: Call[] = [];
  answers: ((res: ServerResponse) => void)[] = [];
  private server = createServer((req, res) => void this.take(req, res));

  async listen(port = 0): Promise<string> {
    await new Promise<void>((done) => this.server.listen(port, '127.0.0.1', done));
    return `http://127.0.0.1:${this.port}`;
  }

  get port(): number {
    return (this.server.address() as AddressInfo).port;
  }

  says(status: number, body: unknown, headers: Record<string, string> = {}): this {
    const text = typeof body === 'string' ? body : JSON.stringify(body);
    this.answers.push((res) => res.writeHead(status, headers).end(text));
    return this;
  }

  async close(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise((done) => this.server.close(done));
  }

  private async take(req: IncomingMessage, res: ServerResponse): Promise<void> {
    let text = '';
    for await (const chunk of req) text += String(chunk);
    this.calls.push({
      method: req.method,
      path: req.url,
      authorization: req.headers.authorization,
      body: text ? JSON.parse(text) : undefined,
    });
    const answer = this.answers.length > 1 ? this.answers.shift() : this.answers[0];
    answer?.(res); // none: never answers
  }
}

const ASHA: TokenRequest = {
  participantId: 'user-42',
  name: 'Asha',
  role: 'student',
  rooms: ['maths-7b'],
};
const TOKEN = { token: 'a.b.c', expiresInSeconds: 3512 };

let fake: FakeAether;
let url: string;
let secret: string;

beforeEach(async () => {
  fake = new FakeAether();
  url = await fake.listen();
  secret = newSecret();
});
afterEach(async () => {
  vi.unstubAllGlobals();
  await fake.close();
});

/** The error that a call ends with; fails if it does not. */
async function failure(call: Promise<unknown>): Promise<AetherError> {
  const err = await call.then(
    () => undefined,
    (e: unknown) => e,
  );
  expect(err).toBeInstanceOf(AetherError);
  return err as AetherError;
}

describe('tokens.create', () => {
  it('asks for a token with the secret in the header, and returns what getToken takes', async () => {
    fake.says(200, { ...TOKEN, somethingNew: 1 });
    const aether = new Aether({ url, secret });
    // Typed as the client's getToken on purpose: a backend passes the answer straight on.
    const getToken: ClientOptions['getToken'] = () => aether.tokens.create({ ...ASHA, ttl: '1h' });
    expect(await getToken({ roomId: 'maths-7b' })).toEqual(TOKEN);
    expect(fake.calls).toEqual([
      {
        method: 'POST',
        path: '/v1/token',
        authorization: `Bearer ${secret}`,
        body: { ...ASHA, ttlSeconds: 3600 },
      },
    ]);
  });

  it('sends only what it was given', async () => {
    fake.says(200, TOKEN);
    const request = { participantId: 'u', role: 'tutor', rooms: ['a', 'b'] } as const;
    await new Aether({ url, secret }).tokens.create(request);
    expect(fake.calls[0]?.body).toEqual(request);
  });

  it.each<[Ttl, number]>([
    ['10s', 10],
    ['90s', 90],
    ['15m', 900],
    ['24h', 86400],
  ])('reads %s as %d seconds', async (ttl, seconds) => {
    fake.says(200, TOKEN);
    await new Aether({ url, secret }).tokens.create({ ...ASHA, ttl });
    expect(fake.calls[0]?.body).toMatchObject({ ttlSeconds: seconds });
  });

  it.each(['1', '', '1.5h', '-1h', '1 h', '1d', '1H', '1e3s', 3600, null])(
    'refuses %j as a length, without asking',
    async (ttl) => {
      const aether = new Aether({ url, secret });
      const err = await failure(aether.tokens.create({ ...ASHA, ttl: ttl as Ttl }));
      expect(err).toMatchObject({ code: 'INVALID_REQUEST', retryable: false });
      expect(fake.calls).toEqual([]);
    },
  );
});

/** What the token address answers, held against the real one in Go and in the sign-in e2e tests. */
interface SharedCase {
  name: string;
  ask: { participantId: string; name?: string; role: string; rooms: string[]; ttlSeconds?: number };
  code: string;
  status: number;
}
const { cases } = JSON.parse(
  readFileSync(new URL('../../../testdata/signin/cases.json', import.meta.url), 'utf8'),
) as { cases: SharedCase[] };

describe('the shared sign-in cases', () => {
  it.each(cases.map((c) => [c.name, c] as const))('%s', async (_, { ask, code, status }) => {
    const { ttlSeconds, ...rest } = ask;
    const request = { ...rest, ttl: ttlSeconds && `${ttlSeconds}s` } as TokenRequest;
    const create = new Aether({ url, secret }).tokens.create(request);
    if (code === 'OK') {
      fake.says(status, TOKEN);
      expect(await create).toEqual(TOKEN);
    } else {
      fake.says(status, { code, message: 'because' });
      expect(await failure(create)).toMatchObject({ code, retryable: false, message: 'because' });
    }
    expect(fake.calls).toHaveLength(1);
    expect(fake.calls[0]?.body).toEqual(ask);
  });
});

describe('when Aether does not answer as it should', () => {
  it('tries once more when a server went away', async () => {
    fake.answers.push((res) => res.socket?.destroy());
    fake.says(503, 'draining').says(200, TOKEN);
    const aether = new Aether({ url, secret });
    expect(await failure(aether.tokens.create(ASHA))).toMatchObject({ code: 'UNAVAILABLE' });
    expect(fake.calls).toHaveLength(2);
    expect(await aether.tokens.create(ASHA)).toEqual(TOKEN);
  });

  it.each([429, 500, 502, 503, 504])('%d may be asked again', async (status) => {
    fake.says(status, '<html>Bad Gateway</html>');
    expect(await failure(new Aether({ url, secret }).tokens.create(ASHA))).toMatchObject({
      code: 'UNAVAILABLE',
      retryable: true,
      message: `Aether answered ${status}`,
    });
    expect(fake.calls).toHaveLength(2);
  });

  it('does not double the calls while all of Aether is down, and tries twice again later', async () => {
    fake.says(503, {});
    const aether = new Aether({ url, secret });
    const ask = async (): Promise<number> => {
      const before = fake.calls.length;
      await aether.tokens.create(ASHA).catch(() => undefined);
      return fake.calls.length - before;
    };
    let calls = 0;
    for (let i = 0; i < 20; i++) calls += await ask();
    expect(calls).toBeLessThanOrEqual(23);
    fake.answers = [];
    fake.says(200, TOKEN);
    for (let i = 0; i < 100; i++) expect(await ask()).toBe(1);
    fake.answers = [];
    fake.says(503, {});
    expect(await ask()).toBe(2);
  }, 20_000);

  it('does not try twice for long while every other call fails', async () => {
    const aether = new Aether({ url, secret });
    for (let i = 0; i < 60; i++) fake.says(503, {}).says(200, TOKEN);
    for (let i = 0; i < 60; i++) await aether.tokens.create(ASHA).catch(() => undefined);
    expect(fake.calls.length).toBeLessThanOrEqual(67);
  }, 20_000);

  it('sends nothing that it cannot write down, and does not blame Aether', async () => {
    const participantId = 42n as unknown as string; // as some databases give an id
    const err = await failure(
      new Aether({ url, secret }).tokens.create({ ...ASHA, participantId }),
    );
    expect(err).toMatchObject({ code: 'INVALID_REQUEST', retryable: false });
    expect(fake.calls).toEqual([]);
  });

  it('gives up on a server that never answers', async () => {
    const aether = new Aether({ url, secret });
    const started = performance.now();
    const err = await failure(aether.tokens.create(ASHA));
    expect(err).toMatchObject({ code: 'UNAVAILABLE', retryable: true });
    expect(err.message).toMatch(/^could not reach Aether: .*timeout/);
    // An app gives its getToken ten seconds.
    expect(performance.now() - started).toBeLessThan(6_000);
  }, 10_000);

  it('says so when nothing listens, and why', async () => {
    const gone = new FakeAether();
    const nowhere = await gone.listen();
    await gone.close();
    const err = await failure(new Aether({ url: nowhere, secret }).tokens.create(ASHA));
    expect(err).toMatchObject({ code: 'UNAVAILABLE', retryable: true });
    expect(err.message).toMatch(/^could not reach Aether: fetch failed: .*ECONNREFUSED/);
  });

  it.each([
    ['a page', 200, '<html>hello</html>'],
    ['another JSON', 200, { ok: true }],
    ['a list', 200, [1]],
    ['an empty token', 200, { token: '', expiresInSeconds: 1 }],
    ['no length', 200, { token: 'a.b.c' }],
    ['not found', 404, '404 page not found'],
    ['a login page', 401, 'who are you?'],
    ['a gateway with codes of its own', 404, { code: 'route_not_found', message: 'no' }],
  ])('%s is not Aether', async (_, status, body) => {
    fake.says(status, body);
    const err = await failure(new Aether({ url, secret }).tokens.create(ASHA));
    expect(err).toMatchObject({ code: 'UNEXPECTED_ANSWER', retryable: false });
    expect(err.message).toContain('url');
    expect(fake.calls).toHaveLength(1);
  });

  it('never follows a redirect, which would take the secret along', async () => {
    const other = new FakeAether().says(200, TOKEN);
    const elsewhere = await other.listen();
    for (const status of [301, 302, 307, 308]) {
      fake.answers = [];
      fake.says(status, '', { Location: `${elsewhere}/v1/token` });
      expect(await failure(new Aether({ url, secret }).tokens.create(ASHA))).toMatchObject({
        code: 'UNEXPECTED_ANSWER',
      });
    }
    expect(other.calls).toEqual([]);
    await other.close();
  });

  it('passes on a code that it does not know yet', async () => {
    fake.says(403, { code: 'SOMETHING_NEW', message: 'because' });
    expect(await failure(new Aether({ url, secret }).tokens.create(ASHA))).toMatchObject({
      code: 'SOMETHING_NEW',
      retryable: false,
    });
  });
});

describe('new Aether', () => {
  const invalid = (make: () => unknown): AetherError => {
    try {
      make();
    } catch (err) {
      expect(err).toBeInstanceOf(AetherError);
      expect(err).toMatchObject({ code: 'INVALID_OPTIONS', retryable: false });
      return err as AetherError;
    }
    throw new Error('it was accepted');
  };

  it('notices a secret that is missing, cut short or mistyped, and does not repeat it', () => {
    for (const bad of [
      undefined,
      '',
      'hello',
      secret.slice(0, -1),
      ` ${secret}`,
      `${secret}\n`,
      secret.replace('aether_sk_', 'aether_pk_'),
      secret.slice(0, 20) + (secret[20] === 'x' ? 'y' : 'x') + secret.slice(21),
    ]) {
      const err = invalid(() => new Aether({ url, secret: bad }));
      if (bad) expect(err.message).not.toContain(bad.trim());
    }
  });

  it('wants the address of the token listener, and does not repeat a wrong one', () => {
    for (const bad of [undefined, '', 'rt.example.com', 'wss://rt.example.com', secret])
      expect(invalid(() => new Aether({ url: bad, secret })).message).toBe(
        'url must be the http(s) address where Aether answers backends',
      );
    for (const bad of [
      'https://me@rt.example.com',
      'https://:pw@rt.example.com',
      'https://rt.example.com/?a=1',
      `${url}/#x`,
    ])
      invalid(() => new Aether({ url: bad, secret }));
  });

  it('takes an address with a path, and with a slash at the end', async () => {
    fake.says(200, TOKEN);
    for (const given of [`${url}/`, `${url}/aether`, `${url}/aether//`])
      await new Aether({ url: given, secret }).tokens.create(ASHA);
    expect(fake.calls.map((c) => c.path)).toEqual([
      '/v1/token',
      '/aether/v1/token',
      '/aether/v1/token',
    ]);
  });

  it.each([
    ['a browser', undefined],
    ['a browser, with a bundler’s process', { env: {}, versions: {} }],
    ['React Native', { env: { NODE_ENV: 'production' } }],
    ['Electron', { versions: { node: '24.1.0', electron: '40.0.0' } }],
    ['NW.js', { versions: { node: '24.1.0', nw: '0.100.0' } }],
  ])('does not run in %s', (_, process) => {
    vi.stubGlobal('process', process);
    let message: string;
    try {
      ({ message } = invalid(() => new Aether({ url, secret })));
    } finally {
      vi.unstubAllGlobals();
    }
    expect(message).toMatch(/needs a server with Node 22/);
  });
});

describe('the secret', () => {
  it('is in nothing that can be printed', async () => {
    const aether = new Aether({ url, secret });
    // Something in between that sends back what it got, as some proxies do on an error.
    fake.says(400, { code: 'INVALID_REQUEST', message: `bad header: Bearer ${secret}` });
    const echoed = await failure(aether.tokens.create(ASHA));
    fake.answers = [];
    fake.says(502, `<pre>Authorization: Bearer ${secret}</pre>`);
    const proxied = await failure(aether.tokens.create(ASHA));
    fake.answers = [];
    fake.says(400, { code: `NO_${secret}` });
    const inTheCode = await failure(aether.tokens.create(ASHA));
    fake.answers = [];
    fake.says(400, { code: 'INVALID_REQUEST', message: `you sent ${secret.slice(0, 40)}` });
    const cutShort = await failure(aether.tokens.create(ASHA));
    // Not HTTP at all. Node's own error then has all of it.
    fake.answers = [(res) => res.socket?.end(`You sent: Bearer ${secret}\r\n`)];
    const notHttp = await failure(aether.tokens.create(ASHA));
    expect(notHttp).toMatchObject({ code: 'UNAVAILABLE', retryable: true });
    await fake.close();
    const gone = await failure(aether.tokens.create(ASHA));
    fake = new FakeAether(); // for afterEach
    await fake.listen();

    const things = {
      aether,
      tokens: aether.tokens,
      echoed,
      proxied,
      inTheCode,
      cutShort,
      notHttp,
      gone,
    };
    for (const [name, thing] of Object.entries(things)) {
      const printed = [
        inspect(thing, { depth: 20, showHidden: true }),
        JSON.stringify(thing),
        JSON.stringify(thing, Object.getOwnPropertyNames(thing)),
        format('%s', thing),
      ].join('\n');
      expect.soft(printed.includes(secret.slice(10, 30)), name).toBe(false);
    }
    expect(echoed.message).toBe('bad header: Bearer aether_sk_…');
  });
});

describe('checksum', () => {
  it('comes out as on the server', () => {
    // The same two values as in go/internal/signin/secret_test.go.
    expect(checksum('123456789')).toBe('3jZRME');
    expect(checksum('')).toBe('000000');
  });
});
