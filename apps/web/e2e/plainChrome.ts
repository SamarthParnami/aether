import { type ChildProcess, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { chromium } from '@playwright/test';

interface Tab {
  targetId: string;
  sessionId: string;
}

/**
 * Chrome as people run it. Playwright keeps every page "visible" and its timers at full speed; a tab
 * opened here is hidden and slowed down as soon as another one is in front of it.
 */
export class PlainChrome {
  private nextId = 0;
  private readonly waiting = new Map<number, (result: unknown) => void>();

  private constructor(
    private readonly child: ChildProcess,
    private readonly ws: WebSocket,
    readonly endpoint: string,
    private readonly profile: string,
  ) {
    ws.onmessage = (m: MessageEvent<string>) => {
      const { id, result } = JSON.parse(m.data) as { id?: number; result?: unknown };
      if (id === undefined) return; // an event, not an answer
      const answer = this.waiting.get(id);
      this.waiting.delete(id);
      if (typeof answer === 'function') answer(result);
    };
  }

  static async start(): Promise<PlainChrome> {
    const profile = await mkdtemp(join(tmpdir(), 'aether-chrome-'));
    const child = spawn(
      chromium.executablePath(),
      [
        '--headless=new',
        '--no-sandbox',
        '--no-first-run',
        '--use-mock-keychain',
        '--password-store=basic',
        '--remote-debugging-port=0',
        `--user-data-dir=${profile}`,
        'about:blank',
      ],
      { stdio: ['ignore', 'ignore', 'pipe'] },
    );
    const endpoint = await new Promise<string>((found, fail) => {
      let text = '';
      child.stderr.on('data', (d: Buffer) => {
        text += d.toString();
        const url = /ws:\/\/\S+/.exec(text)?.[0];
        if (url) found(url);
      });
      child.once('exit', () => fail(new Error(`Chrome did not start: ${text}`)));
    });
    const ws = new WebSocket(endpoint);
    await once(ws, 'open');
    return new PlainChrome(child, ws, endpoint, profile);
  }

  async open(url: string, script = ''): Promise<Tab> {
    const { targetId } = await this.send<Tab>('Target.createTarget', { url: 'about:blank' });
    const { sessionId } = await this.send<Tab>('Target.attachToTarget', {
      targetId,
      flatten: true,
    });
    await this.send('Page.enable', {}, sessionId);
    await this.send('Page.addScriptToEvaluateOnNewDocument', { source: script }, sessionId);
    await this.send('Page.navigate', { url }, sessionId);
    return { targetId, sessionId };
  }
  async show(tab: Tab): Promise<void> {
    await this.send('Target.activateTarget', { targetId: tab.targetId });
  }
  async eval<T>(tab: Tab, expression: string): Promise<T> {
    const params = { expression, returnByValue: true };
    const r = await this.send<{ result: { value: T } }>('Runtime.evaluate', params, tab.sessionId);
    return r.result.value;
  }
  async stop(): Promise<void> {
    this.ws.close();
    this.child.kill('SIGKILL');
    if (this.child.exitCode === null && this.child.signalCode === null)
      await once(this.child, 'exit');
    await rm(this.profile, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
  }

  private send<T>(method: string, params: object, sessionId?: string): Promise<T> {
    const id = ++this.nextId;
    this.ws.send(JSON.stringify({ id, method, params, sessionId }));
    return new Promise((done) => this.waiting.set(id, done as (r: unknown) => void));
  }
}
