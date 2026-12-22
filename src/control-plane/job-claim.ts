export interface PreviousJobClaim {
  status: 'pending' | 'incomplete';
  startedAt?: string;
  nextAttemptAt?: string;
}

export interface JobAttemptReference {
  jobId: string;
  attemptNumber: number;
}

export function previousClaimState(row: Record<string, unknown>): PreviousJobClaim {
  const status = row.status;
  const startedAt = row.started_at;
  const nextAttemptAt = row.next_attempt_at;
  if ((status !== 'pending' && status !== 'incomplete')
    || (startedAt != null && typeof startedAt !== 'string')
    || (nextAttemptAt != null && typeof nextAttemptAt !== 'string')) {
    throw new Error('Invalid queued job state');
  }
  return {
    status,
    ...(startedAt == null ? {} : { startedAt }),
    ...(nextAttemptAt == null ? {} : { nextAttemptAt }),
  };
}
