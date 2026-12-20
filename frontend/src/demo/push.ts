/**
 * Stand-in for the STOMP connection in a demo build. The demo backend publishes to the same
 * destinations notification-service uses, and the pages subscribe through the same wsManager
 * interface, so nothing above lib/websocket.ts knows the difference.
 */

type Handler = (payload: unknown) => void;

class DemoPush {
  private handlers = new Map<string, Set<Handler>>();
  private connected = false;

  /** As with the real service, nothing is delivered until a signed-in user connects. */
  connect(_token: string): Promise<void> {
    this.connected = true;
    return Promise.resolve();
  }

  subscribe<T = unknown>(destination: string, handler: (message: T) => void): () => void {
    let set = this.handlers.get(destination);
    if (!set) {
      set = new Set<Handler>();
      this.handlers.set(destination, set);
    }
    set.add(handler as Handler);
    return () => {
      this.handlers.get(destination)?.delete(handler as Handler);
    };
  }

  deactivate(): void {
    this.connected = false;
  }

  get isConnected(): boolean {
    return this.connected;
  }

  /** Deliver a message to whoever is subscribed, after the current call stack, as a socket would. */
  publish(destination: string, payload: unknown): void {
    if (!this.connected) return;
    window.setTimeout(() => {
      this.handlers.get(destination)?.forEach((h) => h(payload));
    }, 0);
  }
}

export const demoPush = new DemoPush();
