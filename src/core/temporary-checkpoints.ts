import { TemporaryValueStore } from './temporary-values.js';

/** Keeps deferred acknowledgements in their original order until publication completes. */
export class DeferredCheckpointQueue<T> implements Iterable<T>, Disposable {
  private readonly store = new TemporaryValueStore<T>();
  private sequence = 0;

  push(value: T): void {
    this.store.set(String(this.sequence++), value);
  }

  [Symbol.iterator](): IterableIterator<T> {
    return this.store[Symbol.iterator]();
  }

  [Symbol.dispose](): void {
    this.store[Symbol.dispose]();
  }
}

