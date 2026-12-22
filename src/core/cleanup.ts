type CleanupStep = () => unknown;

async function collectCleanupErrors(steps: CleanupStep[], errors: unknown[]): Promise<void> {
  for (const step of steps) {
    try {
      await step();
    } catch (error) {
      errors.push(error);
    }
  }
}

export async function runCleanups(...steps: CleanupStep[]): Promise<void> {
  const errors: unknown[] = [];
  await collectCleanupErrors(steps, errors);
  throwCollectedErrors(errors, 'Multiple cleanup steps failed');
}

export async function runConcurrentCleanups(...steps: CleanupStep[]): Promise<void> {
  const results = await Promise.allSettled(steps.map((step) => Promise.resolve().then(step)));
  const errors = results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []);
  throwCollectedErrors(errors, 'Multiple cleanup steps failed');
}

function describeError(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function throwCollectedErrors(errors: unknown[], message: string): void {
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) {
    throw new AggregateError(errors, `${message} (${errors.map(describeError).join(' | ')})`);
  }
}

export async function rethrowAfterCleanup(error: unknown, ...steps: CleanupStep[]): Promise<never> {
  const errors: unknown[] = [error];
  await collectCleanupErrors(steps, errors);
  if (errors.length === 1) throw error;
  const details = errors.slice(1).map(describeError).join(' | ');
  throw new AggregateError(errors, `The operation failed (${describeError(error)}). Cleanup failed (${details}).`, {
    cause: error,
  });
}
