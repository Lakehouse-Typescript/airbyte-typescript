import type { FileHandle } from 'node:fs/promises';
import { DeferredCheckpointQueue } from './temporary-checkpoints.js';

/** Stage one interval so a failed source read leaves the last acknowledged append intact. */
export class LocalAppendBatch implements Disposable {
  private chunks = new DeferredCheckpointQueue<string>();
  private pending = '';

  push(text: string): void {
    this.pending += text;
    if (this.pending.length >= 64 * 1024) {
      this.chunks.push(this.pending);
      this.pending = '';
    }
  }

  async flush(handle: FileHandle): Promise<void> {
    for (const chunk of this.chunks) await handle.writeFile(chunk, 'utf8');
    if (this.pending.length > 0) await handle.writeFile(this.pending, 'utf8');
    this.chunks[Symbol.dispose]();
    this.chunks = new DeferredCheckpointQueue<string>();
    this.pending = '';
  }

  [Symbol.dispose](): void {
    this.chunks[Symbol.dispose]();
  }
}
