import { readdirSync, readFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { format, inspect } from 'node:util';

import type { ClientOptions } from '@aether-rt/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { checksum } from './aether.js';
import { Aether, AetherError, type RoomCalls, type TokenRequest, type Ttl } from './index.js';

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
  /** What it says while `answers` is empty: by the path, 200 and this, or 503. Or what `by` does. */
  byPath: Record<string, unknown> = {};
  by: ((call: Call, res: ServerResponse) => void) | undefined;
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
    const call: Call = {
      method: req.method,
      path: req.url,
      authorization: req.headers.authorization,
      body: text ? JSON.parse(text) : undefined,
    };
    this.calls.push(call);
    const answer = this.answers.length > 1 ? this.answers.shift() : this.answers[0];
    const { url = '' } = req;
    if (answer) answer(res);
    else if (this.by) this.by(call, res);
    else if (Object.keys(this.byPath).length)
      res.writeHead(url in this.byPath ? 200 : 503).end(JSON.stringify(this.byPath[url] ?? {}));
    // none: never answers
  }
}

const SLIDE = { deckId: 'algebra-1', slideIndex: 3 };
const WRITTEN = { repeated: false, roomSeq: 7 };
const REFUSED = { code: 'TOKEN_REFUSED', message: 'no' };
const own = (n: number, expiresInSeconds = 300): object => ({
  token: `eyJhbGci.eyJ${n}.sig${n}`,
  expiresInSeconds,
});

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
describe('aether.room', () => {
  const sent = (): string[] => fake.calls.map((c) => `${c.path} ${c.authorization}`);

  it('gets a token for the backend itself, and uses it for every call', async () => {
    fake.says(200, own(1)).says(200, WRITTEN);
    const aether = new Aether({ url, secret });
    await aether.room('maths-7b').setSlide(SLIDE, { idempotencyKey: 'start-812' });
    await aether.room('physics').setSlide(SLIDE, { idempotencyKey: 'start-813' });
    expect(fake.calls).toEqual([
      {
        method: 'POST',
        path: '/v1/service-token',
        authorization: `Bearer ${secret}`,
        body: {},
      },
      ...[
        ['maths-7b', 'start-812'],
        ['physics', 'start-813'],
      ].map(([roomId, idempotencyKey]) => ({
        method: 'POST',
        path: '/v1/commit',
        authorization: 'Bearer eyJhbGci.eyJ1.sig1',
        body: { roomId, event: { slideSet: SLIDE }, idempotencyKey },
      })),
    ]);
  });

  it('asks for one token when many calls start at once', async () => {
    fake.says(200, own(1)).says(200, WRITTEN);
    const room = new Aether({ url, secret }).room('maths-7b');
    await Promise.all(Array.from({ length: 20 }, () => room.setSlide(SLIDE)));
    expect(fake.calls.filter((c) => c.path === '/v1/service-token')).toHaveLength(1);
    expect(fake.calls).toHaveLength(21);
  });

  it('writes each kind of event as Aether reads it', async () => {
    fake.says(200, own(1)).says(200, WRITTEN);
    const room = new Aether({ url, secret }).room('maths-7b');
    await room.setMuted('user-42', true);
    await room.setHand('user-42', false);
    await room.removeParticipant('user-42');
    await room.readmitParticipant('user-42');
    await room.setValue('title', 'Brüche');
    await room.setValue('bytes', new Uint8Array([9, 0, 255, 9]).subarray(1, 3));
    expect(fake.calls.slice(1).map((c) => (c.body as { event: unknown }).event)).toEqual([
      { muteSet: { participantId: 'user-42', muted: true } },
      { handRaise: { participantId: 'user-42', raised: false } },
      { removalSet: { participantId: 'user-42', removed: true } },
      { removalSet: { participantId: 'user-42', removed: false } },
      { kvSet: { key: 'title', value: Buffer.from('Brüche').toString('base64') } },
      { kvSet: { key: 'bytes', value: 'AP8=' } },
    ]);
  });

  it('tries again under the same key, and makes a key for every call', async () => {
    fake.says(200, own(1));
    fake.answers.push((res) => res.socket?.destroy());
    fake.says(200, { repeated: true }).says(200, WRITTEN);
    const room = new Aether({ url, secret }).room('maths-7b');
    expect(await room.setSlide(SLIDE)).toBeUndefined(); // it got in, whichever try it was
    await room.setSlide(SLIDE);
    const keys = fake.calls
      .slice(1)
      .map((c) => (c.body as { idempotencyKey: string }).idempotencyKey);
    expect(keys).toHaveLength(3);
    expect(keys[0]).toMatch(/^.{20,}$/);
    expect(keys[1]).toBe(keys[0]);
    expect(keys[2]).not.toBe(keys[0]);
  });

  it('gets the next token before the old one ends, while calls go on with the old one', async () => {
    vi.useFakeTimers({ toFake: ['performance'] });
    try {
      fake.says(200, own(1)).says(200, WRITTEN);
      const room = new Aether({ url, secret }).room('maths-7b');
      await room.setSlide(SLIDE);
      vi.advanceTimersByTime(239_000); // 61 s are left
      await room.setSlide(SLIDE);
      expect(fake.calls).toHaveLength(3);

      vi.advanceTimersByTime(2_000);
      fake.answers = [];
      fake.byPath = { '/v1/service-token': own(2), '/v1/commit': WRITTEN };
      await room.setSlide(SLIDE);
      await vi.waitFor(() => expect(fake.calls).toHaveLength(5));
      expect(sent().slice(3).sort()).toEqual([
        '/v1/commit Bearer eyJhbGci.eyJ1.sig1',
        `/v1/service-token Bearer ${secret}`,
      ]);
      await vi.waitFor(async () => {
        await room.setSlide(SLIDE);
        expect(sent().at(-1)).toBe('/v1/commit Bearer eyJhbGci.eyJ2.sig2');
      });

      vi.advanceTimersByTime(296_000); // 4 s are left: too few to send the old one
      fake.byPath = { '/v1/service-token': own(3), '/v1/commit': WRITTEN };
      await room.setSlide(SLIDE);
      expect(sent().slice(-2)).toEqual([
        `/v1/service-token Bearer ${secret}`,
        '/v1/commit Bearer eyJhbGci.eyJ3.sig3',
      ]);
    } finally {
      vi.useRealTimers();
    }
  });

  it('goes on with the old token while there is no new one', async () => {
    vi.useFakeTimers({ toFake: ['performance'] });
    try {
      fake.says(200, own(1)).says(200, WRITTEN);
      const room = new Aether({ url, secret }).room('maths-7b');
      await room.setSlide(SLIDE);
      vi.advanceTimersByTime(260_000);
      fake.answers = [];
      fake.byPath = { '/v1/commit': WRITTEN }; // and 503 for the rest
      await room.setSlide(SLIDE);
      // It tried twice, and nobody waited for it: that must not end the process.
      await vi.waitFor(() =>
        expect(sent().filter((c) => c.includes('service-token'))).toHaveLength(3),
      );
      await new Promise((done) => setTimeout(done, 50));
      vi.advanceTimersByTime(39_000);
      expect(await failure(room.setSlide(SLIDE))).toMatchObject({ code: 'UNAVAILABLE' });
    } finally {
      vi.useRealTimers();
    }
  });

  it('gets a new token when Aether refuses the one it has, once', async () => {
    fake.says(200, own(1)).says(401, REFUSED).says(200, own(2)).says(200, WRITTEN);
    const room = new Aether({ url, secret }).room('maths-7b');
    await room.setSlide(SLIDE);
    expect(sent().map((c) => c.replace(secret, 'secret'))).toEqual([
      '/v1/service-token Bearer secret',
      '/v1/commit Bearer eyJhbGci.eyJ1.sig1',
      '/v1/service-token Bearer secret',
      '/v1/commit Bearer eyJhbGci.eyJ2.sig2',
    ]);
    const [first, second] = [fake.calls[1]?.body, fake.calls[3]?.body];
    expect(second).toEqual(first);

    fake.answers = [];
    fake.says(401, REFUSED).says(200, own(3)).says(401, REFUSED);
    const before = fake.calls.length;
    expect(await failure(room.setSlide(SLIDE))).toMatchObject({
      code: 'UNAVAILABLE',
      retryable: true,
    });
    expect(fake.calls.length - before).toBe(3); // refused, a new token, refused
  });

  it('gets one new token when many calls are refused, one later than the other', async () => {
    fake.says(200, own(1)).says(200, WRITTEN);
    const room = new Aether({ url, secret }).room('maths-7b');
    await room.setSlide(SLIDE);
    let wait = 0;
    fake.answers = [];
    fake.by = (call, res) => {
      const old = call.authorization?.endsWith('sig1');
      const [status, body] =
        call.path === '/v1/service-token' ? [200, own(2)] : old ? [401, REFUSED] : [200, WRITTEN];
      setTimeout(() => res.writeHead(status).end(JSON.stringify(body)), old ? (wait += 60) : 0);
    };
    await Promise.all([1, 2, 3].map(() => room.setSlide(SLIDE)));
    expect(sent().filter((c) => c.includes('service-token'))).toHaveLength(2);
  });

  it('says why a secret cannot act in a room', async () => {
    fake.says(403, { code: 'NOT_ALLOWED', message: 'a backend acts in a room as an admin' });
    const room = new Aether({ url, secret }).room('maths-7b');
    expect(await failure(room.setSlide(SLIDE))).toMatchObject({
      code: 'NOT_ALLOWED',
      retryable: false,
      message: 'a backend acts in a room as an admin',
    });
    expect(fake.calls).toHaveLength(1);
  });

  it('knows an answer that is not Aether’s, or from a server that is too old', async () => {
    fake.says(200, own(1)).says(200, { ok: true });
    const room = new Aether({ url, secret }).room('maths-7b');
    expect(await failure(room.setSlide(SLIDE))).toMatchObject({ code: 'UNEXPECTED_ANSWER' });
    fake.answers = [];
    fake.says(404, '404 page not found');
    const err = await failure(new Aether({ url, secret }).room('maths-7b').setSlide(SLIDE));
    expect(err).toMatchObject({ code: 'UNEXPECTED_ANSWER' });
    expect(err.message).toContain('too old');
  });

  // Each of these would do something else than what was asked, and Aether could not tell.
  it.each<[string, (r: RoomCalls) => Promise<void>]>([
    ['no slide', (r) => r.setSlide(undefined as unknown as typeof SLIDE)],
    ['no index', (r) => r.setSlide({ deckId: 'a' } as typeof SLIDE)],
    ['NaN as a slide', (r) => r.setSlide({ deckId: 'a', slideIndex: NaN })],
    ['half a slide', (r) => r.setSlide({ deckId: 'a', slideIndex: 1.5 })],
    ['a slide before the first', (r) => r.setSlide({ deckId: 'a', slideIndex: -1 })],
    ['a slide that is too far', (r) => r.setSlide({ deckId: 'a', slideIndex: 2 ** 32 })],
    ['no deck', (r) => r.setSlide({ slideIndex: 1 } as typeof SLIDE)],
    ['nobody', (r) => r.setMuted('', true)],
    ['nothing to do', (r) => r.setMuted('u', undefined as unknown as boolean)],
    ['a hand of nobody', (r) => r.setHand(undefined as unknown as string, true)],
    ['the removal of nobody', (r) => r.removeParticipant('')],
    ['a value without a key', (r) => r.setValue('', 'x')],
    ['a value of another kind', (r) => r.setValue('k', 7 as unknown as string)],
    ['an empty idempotency key', (r) => r.setSlide(SLIDE, { idempotencyKey: '' })],
  ])('refuses %s, without asking', async (_, call) => {
    const err = await failure(call(new Aether({ url, secret }).room('maths-7b')));
    expect(err).toMatchObject({ code: 'INVALID_REQUEST', retryable: false });
    expect(fake.calls).toEqual([]);
  });

  it('shows its token in nothing that can be printed', async () => {
    const aether = new Aether({ url, secret });
    const room = aether.room('maths-7b');
    const { token } = own(1) as { token: string };
    fake.says(200, own(1)).says(403, { code: 'NOT_ALLOWED', message: `you sent Bearer ${token}` });
    const echoed = await failure(room.setSlide(SLIDE));
    fake.answers = [(res) => res.socket?.end(`You sent: Bearer ${token}\r\n`)];
    const notHttp = await failure(room.setSlide(SLIDE));
    for (const [name, thing] of Object.entries({ aether, room, echoed, notHttp })) {
      const printed = [
        inspect(thing, { depth: 20, showHidden: true }),
        JSON.stringify(thing, Object.getOwnPropertyNames(thing)),
      ].join('\n');
      expect.soft(printed, name).not.toMatch(/eyJ1|sig1/);
      expect.soft(printed.includes(secret.slice(10, 30)), name).toBe(false);
    }
    expect(echoed.message).toBe('you sent Bearer eyJ…');
  });
});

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

  it('tries twice again some time after an outage, also when it has little to ask', async () => {
    vi.useFakeTimers({ toFake: ['performance'] });
    try {
      fake.says(503, {});
      const aether = new Aether({ url, secret });
      for (let i = 0; i < 15; i++) await aether.tokens.create(ASHA).catch(() => undefined);
      const calls = async (): Promise<number> => {
        const before = fake.calls.length;
        await aether.tokens.create(ASHA).catch(() => undefined);
        return fake.calls.length - before;
      };
      vi.advanceTimersByTime(60_000);
      expect(await calls()).toBe(1);
      vi.advanceTimersByTime(90_000);
      expect(await calls()).toBe(2);
    } finally {
      vi.useRealTimers();
    }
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

  it('can be built into an app, which then hears why that is wrong', () => {
    // An import of Node's own would stop the build, with no word about the secret.
    const files = readdirSync(new URL('.', import.meta.url)).filter((f) => !f.includes('.test.'));
    expect(files).toContain('index.ts');
    for (const file of files)
      expect(readFileSync(new URL(file, import.meta.url), 'utf8'), file).not.toMatch(
        /(from|import) '(node:|\w+')/,
      );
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
