/** A listener set whose subscriptions are independent, even for the same function added twice. */
export class Emitter<A extends unknown[]> {
  private readonly entries = new Set<{ fn: (...args: A) => void }>();

  add(fn: (...args: A) => void): () => void {
    const entry = { fn };
    this.entries.add(entry);
    return () => void this.entries.delete(entry);
  }

  emit(...args: A): void {
    // Copied, so a listener added during this emit waits for the next one.
    for (const entry of [...this.entries]) if (this.entries.has(entry)) entry.fn(...args);
  }
}
