import { type SocketHeaders } from '@aether-rt/client';

import { FakeServer, type FakeSocket } from '../../../react/src/testing/fakeServer.js';

/** The React packages' fake server, behind WebSockets, and what the phone sent to open them. */
export class PhoneServer extends FakeServer {
  /** While true, a dial gets no answer at all. */
  silent = false;
  readonly handshakes: { url: string; headers: SocketHeaders | undefined }[] = [];

  openSocket = (url: string, headers?: SocketHeaders): WebSocket => {
    this.handshakes.push({ url, headers });
    const transport: FakeSocket = this.dial() as FakeSocket;
    if (this.silent) return { close: () => undefined } as unknown as WebSocket;
    const socket = {
      send: (data: Uint8Array) => transport.send(data),
      close: () => transport.close(),
    } as unknown as WebSocket;
    transport
      .open({
        onMessage: (data) =>
          void socket.onmessage?.({ data: data.slice().buffer } as unknown as MessageEvent),
        onClose: (_, close) => void socket.onclose?.({ code: 1006, ...close } as CloseEvent),
      })
      .then(
        () => void socket.onopen?.({} as Event),
        () => void socket.onclose?.({ code: 1006, reason: '' } as CloseEvent),
      );
    return socket;
  };

  /** What this room's latest connection has sent, by kind; a goodbye counts as `leaving`. */
  sent(socket = this.sockets.at(-1)): string[] {
    return (socket?.received ?? []).map(({ body }) =>
      body.case === 'broadcast' &&
      body.value.body?.kind.case === 'presence' &&
      body.value.body.kind.value.leaving
        ? 'leaving'
        : String(body.case),
    );
  }
}
