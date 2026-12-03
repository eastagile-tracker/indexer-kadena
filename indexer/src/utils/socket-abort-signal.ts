// graphql-ws builds the context on every subscribe message, so a per-call 'close' listener
// piled up on long-lived sockets (MaxListenersExceededWarning at the 11th subscription).
// One controller per socket keeps a single listener, shared by all of its subscriptions.

interface ClosableSocket {
  addEventListener(type: 'close', listener: () => void): void;
}

const controllersBySocket = new WeakMap<ClosableSocket, AbortController>();

export function getSocketAbortSignal(socket: ClosableSocket): AbortSignal {
  const existing = controllersBySocket.get(socket);
  if (existing) return existing.signal;

  const controller = new AbortController();
  socket.addEventListener('close', () => controller.abort());
  controllersBySocket.set(socket, controller);
  return controller.signal;
}
