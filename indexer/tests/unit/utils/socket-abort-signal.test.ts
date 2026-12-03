import { EventEmitter } from 'events';
import { AddressInfo } from 'net';
import { WebSocket, WebSocketServer } from 'ws';
import { useServer } from 'graphql-ws/lib/use/ws';
import { createClient } from 'graphql-ws';
import { makeExecutableSchema } from '@graphql-tools/schema';
import { getSocketAbortSignal } from '../../../src/utils/socket-abort-signal';

class FakeSocket extends EventEmitter {
  addEventListener(type: 'close', listener: () => void) {
    this.on(type, listener);
  }
}

describe('getSocketAbortSignal', () => {
  it('registers a single close listener however many subscriptions share the socket', () => {
    const socket = new FakeSocket();

    const signals = Array.from({ length: 12 }, () => getSocketAbortSignal(socket));

    expect(socket.listenerCount('close')).toBe(1);
    signals.forEach(signal => expect(signal).toBe(signals[0]));
  });

  it('aborts the signal when the socket closes', () => {
    const socket = new FakeSocket();
    const signal = getSocketAbortSignal(socket);

    expect(signal.aborted).toBe(false);
    socket.emit('close');
    expect(signal.aborted).toBe(true);
  });

  it('keeps signals of different sockets independent', () => {
    const first = new FakeSocket();
    const second = new FakeSocket();
    const firstSignal = getSocketAbortSignal(first);
    const secondSignal = getSocketAbortSignal(second);

    first.emit('close');

    expect(firstSignal.aborted).toBe(true);
    expect(secondSignal.aborted).toBe(false);
  });

  describe('with graphql-ws over a real WebSocket', () => {
    const schema = makeExecutableSchema({
      typeDefs: 'type Query { ok: Boolean } type Subscription { tick: Int }',
      resolvers: {
        Subscription: {
          tick: {
            subscribe: async function* () {
              for (let i = 0; ; i++) {
                yield { tick: i };
                await new Promise(resolve => setTimeout(resolve, 20));
              }
            },
          },
        },
      },
    });

    let wsServer: WebSocketServer;
    let serverSocket: WebSocket;
    const contextSignals: AbortSignal[] = [];
    const warnings: Error[] = [];
    const onWarning = (warning: Error) => warnings.push(warning);

    beforeAll(async () => {
      process.on('warning', onWarning);
      wsServer = new WebSocketServer({ host: '127.0.0.1', port: 0 });
      wsServer.on('connection', socket => (serverSocket = socket));
      useServer(
        {
          schema,
          context: async ctx => {
            const signal = getSocketAbortSignal(ctx.extra.socket);
            contextSignals.push(signal);
            return { signal };
          },
        },
        wsServer,
      );
      await new Promise(resolve => wsServer.once('listening', resolve));
    });

    afterAll(async () => {
      process.off('warning', onWarning);
      wsServer.clients.forEach(socket => socket.terminate());
      await new Promise(resolve => wsServer.close(resolve));
    });

    it('does not accumulate close listeners across subscriptions on one connection', async () => {
      const { port } = wsServer.address() as AddressInfo;
      const client = createClient({
        url: `ws://127.0.0.1:${port}`,
        webSocketImpl: WebSocket,
        lazy: false,
      });

      const subscribeOnce = () =>
        new Promise<void>((resolve, reject) => {
          const unsubscribe = client.subscribe(
            { query: 'subscription { tick }' },
            {
              next: () => {
                unsubscribe();
                resolve();
              },
              error: reject,
              complete: () => {},
            },
          );
        });

      try {
        await subscribeOnce();
        const listenersAfterFirst = serverSocket.listenerCount('close');
        for (let i = 0; i < 11; i++) await subscribeOnce();
        await new Promise(resolve => setImmediate(resolve));

        expect(contextSignals).toHaveLength(12);
        expect(serverSocket.listenerCount('close')).toBe(listenersAfterFirst);
        expect(warnings.filter(w => w.name === 'MaxListenersExceededWarning')).toHaveLength(0);
        expect(contextSignals.every(signal => !signal.aborted)).toBe(true);
      } catch (error) {
        await client.dispose();
        throw error;
      }

      const closed = new Promise(resolve => serverSocket.once('close', resolve));
      await client.dispose();
      await closed;

      expect(contextSignals.every(signal => signal.aborted)).toBe(true);
    });
  });
});
