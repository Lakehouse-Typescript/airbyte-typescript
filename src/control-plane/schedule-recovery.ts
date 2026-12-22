import { nextScheduledRun } from './scheduling.js';
import type { ConnectionSchedule } from './types.js';

// Restore schedules when a worker stopped after finishing a job but before rescheduling it.
const missingScheduledRunsQuery = `
  SELECT candidate.connection_id, candidate.schedule_json, candidate.schedule_type,
    (SELECT MAX(CASE WHEN job.status = 'cancelled' OR job.job_type IN ('clear', 'reset')
       OR NOT EXISTS (SELECT 1 FROM job_attempts AS attempt WHERE attempt.job_id = job.job_id)
       THEN job.ended_at ELSE COALESCE(job.started_at, job.created_at) END) FROM jobs AS job
     WHERE job.connection_id = candidate.connection_id
       AND job.status IN ('succeeded', 'failed', 'cancelled', 'incomplete')
       AND (job.triggered_by = 'scheduled'
         OR job.started_at IS NOT NULL AND job.job_type IN ('sync', 'refresh'))
       AND job.ended_at IS NOT NULL AND job.next_attempt_at IS NULL) AS schedule_from
  FROM connections AS candidate
  WHERE candidate.deleted_at IS NULL AND candidate.status = 'active' AND candidate.schedule_exhausted = 0
    AND candidate.mapping_refresh_required = 0
    AND candidate.schedule_type IN ('basic', 'cron') AND candidate.next_run_at IS NULL
    AND EXISTS (SELECT 1 FROM jobs AS completed
      WHERE completed.connection_id = candidate.connection_id AND completed.ended_at IS NOT NULL
        AND (completed.triggered_by = 'scheduled'
          OR completed.started_at IS NOT NULL AND completed.job_type IN ('sync', 'refresh'))
        AND completed.next_attempt_at IS NULL
        AND completed.status IN ('succeeded', 'failed', 'cancelled', 'incomplete'))
    AND NOT EXISTS (SELECT 1 FROM jobs AS active
      WHERE active.connection_id = candidate.connection_id
        AND (active.status IN ('pending', 'running')
          OR (active.status = 'incomplete' AND active.next_attempt_at IS NOT NULL)))
`;

export function missingScheduledRunsPage(hasCursor: boolean, postgres: boolean): string {
  const cursor = postgres ? '$1' : '?';
  const limit = postgres ? (hasCursor ? '$2' : '$1') : '?';
  return missingScheduledRunsQuery
    + (hasCursor ? ` AND candidate.connection_id > ${cursor}` : '')
    + ` ORDER BY candidate.connection_id LIMIT ${limit}`
    + (postgres ? ' FOR UPDATE OF candidate SKIP LOCKED' : '');
}

const reportedFailures = new Map<string, number>();

export function recoverNextScheduledRun(
  connectionId: string,
  scheduleJson: string,
  scheduleType: string,
  scheduleFrom: string,
): string | null | undefined {
  try {
    const schedule: unknown = JSON.parse(scheduleJson);
    if (schedule === null || typeof schedule !== 'object' || Array.isArray(schedule)) {
      throw new TypeError('Stored schedule is invalid');
    }
    const scheduleObject = schedule as Record<string, unknown>;
    if (!Object.hasOwn(scheduleObject, 'scheduleType')
      || scheduleObject.scheduleType !== scheduleType
      || !(scheduleType === 'basic' && Object.hasOwn(scheduleObject, 'basicTiming')
        && typeof scheduleObject.basicTiming === 'string'
        || scheduleType === 'cron' && Object.hasOwn(scheduleObject, 'cronExpression')
        && typeof scheduleObject.cronExpression === 'string')) {
      throw new TypeError('Stored schedule is invalid');
    }
    const next = nextScheduledRun(schedule as ConnectionSchedule, new Date(scheduleFrom));
    reportedFailures.delete(connectionId);
    return next ?? null;
  } catch (error) {
    const now = Date.now();
    const lastReported = reportedFailures.get(connectionId);
    if (lastReported === undefined || now - lastReported >= 300_000) {
      if (reportedFailures.size >= 10_000) reportedFailures.delete(reportedFailures.keys().next().value!);
      reportedFailures.set(connectionId, now);
      const message = error instanceof Error ? error.message : String(error);
      process.stderr.write(`Could not restore schedule for connection ${connectionId}: ${message.replace(/[\r\n]/gu, ' ')}\n`);
    }
    return undefined;
  }
}
