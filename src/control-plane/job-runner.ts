import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import type { ClaimedJob, ControlPlaneRepository } from './sqlite-store.js';
import { ControlPlaneError, ControlPlaneService } from './service.js';
import { ConfigurationError } from '../core/errors.js';
import { SyncAttemptError } from '../engine/sync.js';
import type { SyncProgress, SyncResult } from '../engine/sync.js';
import type { AirbyteFailureType } from '../protocol/types.js';
import type { JobResource } from './types.js';
import { nextJobRetryState, workerOwnershipLostMessage, workerStoppedMessage } from './job-retry.js';
import { maximumJobConcurrency } from './job-limits.js';
import { rethrowAfterCleanup, throwCollectedErrors } from '../core/cleanup.js';
import { createPublicWebhookDispatcher, WebhookTargetPolicyError } from './webhook-target-policy.js';

export interface JobRetryPolicy {
  maxCompleteFailures: number;
  maxPartialFailures: number;
  completeFailureBackoffMs: number[];
}

const defaultRetryPolicy: JobRetryPolicy = {
  maxCompleteFailures: 5,
  maxPartialFailures: 10,
  completeFailureBackoffMs: [10_000, 30_000, 90_000, 270_000],
};

const defaultJobTimeoutMs = 30 * 24 * 60 * 60_000;
const maximumTimerDelayMs = 2_147_483_647;
const maximumDateTimestampMs = 8_640_000_000_000_000;

interface ActiveJob {
  controller: AbortController;
}

export class SyncJobRunner {
  private accepting = true;
  private shuttingDown = false;
  private readonly waiters = new Set<() => void>();
  private notificationVersion = 0;
  private workers: Promise<void>[] = [];
  private scheduleTimer: NodeJS.Timeout | undefined;
  private notificationTimer: NodeJS.Timeout | undefined;
  private recoveryTimer: NodeJS.Timeout | undefined;
  private cancellationTimer: NodeJS.Timeout | undefined;
  private ownershipTimer: NodeJS.Timeout | undefined;
  private readonly activeJobs = new Map<string, ActiveJob>();
  private readonly retryPolicy: JobRetryPolicy;
  private readonly jobTimeoutMs: number;
  private readonly concurrency: number;
  private readonly ownershipId = randomUUID();
  private ownsRepository = false;
  private started = false;
  private starting: Promise<void> | undefined;
  private closing?: Promise<void>;
  private notificationDispatch: Promise<void> | undefined;
  private scheduleDispatch: Promise<void> | undefined;
  private cancellationDispatch: Promise<void> | undefined;
  private recoveryDispatch: Promise<void> | undefined;
  private ownershipDispatch: Promise<void> | undefined;
  private ownershipLost = false;
  private ownershipVersion = 0;
  private ownershipController = new AbortController();
  private stopObservingOwnership: (() => void) | undefined;

  constructor(
    private readonly repository: ControlPlaneRepository,
    private readonly service: ControlPlaneService,
    concurrency = 2,
    retryPolicy?: Partial<JobRetryPolicy>,
    jobTimeoutMs = defaultJobTimeoutMs,
    allowPrivateWebhookTargets = false,
  ) {
    if (!Number.isSafeInteger(concurrency) || concurrency < 1 || concurrency > maximumJobConcurrency) {
      throw new TypeError(`Job concurrency must be a whole number from 1 to ${maximumJobConcurrency}`);
    }
    this.retryPolicy = resolveRetryPolicy(retryPolicy);
    if (!Number.isSafeInteger(jobTimeoutMs) || jobTimeoutMs < 1) {
      throw new TypeError('Job timeout must be a positive safe integer');
    }
    this.jobTimeoutMs = jobTimeoutMs;
    this.concurrency = concurrency;
    if (typeof allowPrivateWebhookTargets !== 'boolean') {
      throw new TypeError('allowPrivateWebhookTargets must be a boolean');
    }
    this.allowPrivateWebhookTargets = allowPrivateWebhookTargets;
  }

  private readonly allowPrivateWebhookTargets: boolean;

  async start(): Promise<void> {
    if (this.started || this.starting) throw new Error('Job runner has already started');
    if (this.shuttingDown) throw new Error('Job runner has stopped');
    const starting = Promise.resolve().then(() => this.startRunner());
    this.starting = starting;
    try {
      await starting;
    } finally {
      this.starting = undefined;
    }
  }

  private async startRunner(): Promise<void> {
    this.assertStarting();
    if (!await this.repository.acquireWorkerOwnership(this.ownershipId)) {
      throw new Error('Another active job runner already owns this database');
    }
    this.ownsRepository = true;
    try {
      this.stopObservingOwnership = this.repository.onWorkerOwnershipLost?.(() => this.handleOwnershipLost());
      this.assertStarting();
      await this.repository.recoverWebhookDeliveries();
      this.assertStarting();
      await this.repository.recoverRunningJobs();
      this.assertStarting();
    } catch (error) {
      return rethrowAfterCleanup(error,
        () => this.stopOwnershipObservation(),
        async () => {
          await this.repository.releaseWorkerOwnership(this.ownershipId);
          this.ownsRepository = false;
        },
      );
    }
    this.started = true;
    this.workers = Array.from({ length: this.concurrency }, () => this.runWorker());
    this.scheduleTimer = setInterval(() => { void this.enqueueDueSchedules(); }, 1_000);
    this.notificationTimer = setInterval(() => this.dispatchWebhookDeliveries(), 1_000);
    this.recoveryTimer = setInterval(() => { void this.recoverOrphanedJobs(); }, 5_000);
    this.cancellationTimer = setInterval(() => { void this.dispatchRequestedCancellations(); }, 500);
    this.ownershipTimer = setInterval(() => { void this.verifyWorkerOwnership(); }, 1_000);
    this.scheduleTimer.unref();
    this.notificationTimer.unref();
    this.recoveryTimer.unref();
    this.cancellationTimer.unref();
    this.ownershipTimer.unref();
    this.enqueueDueSchedules();
    this.dispatchWebhookDeliveries();
  }

  private assertStarting(): void {
    if (this.shuttingDown) throw new Error('Job runner stopped during startup');
  }

  notify(): void {
    this.notificationVersion += 1;
    for (const wake of this.waiters) wake();
    this.waiters.clear();
  }

  async prometheusMetrics(): Promise<string> {
    const snapshot = await this.repository.getOperationalMetrics();
    const lines = [
      '# HELP airbyte_jobs Number of jobs by status.',
      '# TYPE airbyte_jobs gauge',
      ...(['pending', 'running', 'succeeded', 'failed', 'incomplete', 'cancelled'] as const)
        .map((status) => `airbyte_jobs{status="${status}"} ${snapshot.jobsByStatus[status]}`),
      '# HELP airbyte_job_attempts Number of job attempts by status.',
      '# TYPE airbyte_job_attempts gauge',
      ...(['running', 'succeeded', 'failed', 'cancelled'] as const)
        .map((status) => `airbyte_job_attempts{status="${status}"} ${snapshot.attemptsByStatus[status]}`),
      '# HELP airbyte_connections Number of non-retired connections by status.',
      '# TYPE airbyte_connections gauge',
      ...(['active', 'inactive', 'deprecated'] as const)
        .map((status) => `airbyte_connections{status="${status}"} ${snapshot.connectionsByStatus[status]}`),
      '# HELP airbyte_job_queue_depth Number of jobs ready for a worker.',
      '# TYPE airbyte_job_queue_depth gauge',
      `airbyte_job_queue_depth ${snapshot.queuedJobs}`,
      '# HELP airbyte_job_retry_waiting Number of jobs waiting for retry backoff.',
      '# TYPE airbyte_job_retry_waiting gauge',
      `airbyte_job_retry_waiting ${snapshot.retryWaitingJobs}`,
      '# HELP airbyte_job_queue_oldest_seconds Age of the oldest ready job in seconds.',
      '# TYPE airbyte_job_queue_oldest_seconds gauge',
      `airbyte_job_queue_oldest_seconds ${snapshot.oldestQueuedAt === undefined
        ? 0
        : Math.max(0, (Date.now() - Date.parse(snapshot.oldestQueuedAt)) / 1000)}`,
      '# HELP airbyte_worker_active_jobs Number of jobs running in this worker.',
      '# TYPE airbyte_worker_active_jobs gauge',
      `airbyte_worker_active_jobs ${this.activeJobs.size}`,
      '# HELP airbyte_worker_concurrency Maximum parallel jobs configured for this worker.',
      '# TYPE airbyte_worker_concurrency gauge',
      `airbyte_worker_concurrency ${this.concurrency}`,
      '# HELP airbyte_worker_job_timeout_seconds Maximum duration of a job attempt.',
      '# TYPE airbyte_worker_job_timeout_seconds gauge',
      `airbyte_worker_job_timeout_seconds ${this.jobTimeoutMs / 1000}`,
      '# HELP airbyte_record_counts_checkpointed_attempts Attempts with checkpoint-based record totals.',
      '# TYPE airbyte_record_counts_checkpointed_attempts gauge',
      `airbyte_record_counts_checkpointed_attempts ${snapshot.checkpointedRecordCountAttempts}`,
      '# HELP airbyte_records_read Records read across recorded job attempts.',
      '# TYPE airbyte_records_read gauge',
      `airbyte_records_read ${snapshot.recordsRead}`,
      '# HELP airbyte_records_passed_to_destination Records passed to destinations across attempts.',
      '# TYPE airbyte_records_passed_to_destination gauge',
      `airbyte_records_passed_to_destination ${snapshot.recordsPassedToDestination}`,
      '# HELP airbyte_records_committed Records committed across recorded job attempts.',
      '# TYPE airbyte_records_committed gauge',
      `airbyte_records_committed ${snapshot.recordsCommitted}`,
      '# HELP airbyte_records_rejected Records rejected across recorded job attempts.',
      '# TYPE airbyte_records_rejected gauge',
      `airbyte_records_rejected ${snapshot.recordsRejected}`,
      '# HELP airbyte_checkpoints_committed Destination-acknowledged checkpoints across attempts.',
      '# TYPE airbyte_checkpoints_committed gauge',
      `airbyte_checkpoints_committed ${snapshot.checkpointsCommitted}`,
      '# HELP airbyte_webhook_deliveries Workspace webhook deliveries by status.',
      '# TYPE airbyte_webhook_deliveries gauge',
      ...(['pending', 'sending', 'delivered', 'failed'] as const).map(
        (status) => `airbyte_webhook_deliveries{status="${status}"} ${snapshot.webhookDeliveriesByStatus[status]}`,
      ),
    ];
    return lines.join('\n') + '\n';
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (!this.closing) {
      this.accepting = false;
      this.shuttingDown = true;
      if (this.scheduleTimer !== undefined) clearInterval(this.scheduleTimer);
      if (this.notificationTimer !== undefined) clearInterval(this.notificationTimer);
      if (this.recoveryTimer !== undefined) clearInterval(this.recoveryTimer);
      if (this.cancellationTimer !== undefined) clearInterval(this.cancellationTimer);
      if (this.ownershipTimer !== undefined) clearInterval(this.ownershipTimer);
      this.notify();
      for (const active of this.activeJobs.values()) active.controller.abort();
      this.closing = this.stopAndRecover();
    }
    return this.closing;
  }

  private async stopAndRecover(): Promise<void> {
    await this.starting?.catch(() => undefined);
    const results = await Promise.allSettled([
      ...this.workers,
      this.scheduleDispatch,
      this.cancellationDispatch,
      this.notificationDispatch,
      this.recoveryDispatch,
      this.ownershipDispatch,
    ]);
    const failures: unknown[] = results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []);
    if (this.ownsRepository) {
      if (!this.ownershipLost) {
        try {
          await this.repository.recoverRunningJobs();
        } catch (error) {
          failures.push(error);
        }
      }
      try {
        await this.repository.releaseWorkerOwnership(this.ownershipId);
        this.ownsRepository = false;
      } catch (error) {
        failures.push(error);
      }
    }
    try {
      this.stopOwnershipObservation();
    } catch (error) {
      failures.push(error);
    }
    throwCollectedErrors(failures, 'Could not shut down the job runner cleanly');
  }

  private stopOwnershipObservation(): void {
    const stop = this.stopObservingOwnership;
    this.stopObservingOwnership = undefined;
    stop?.();
  }

  async cancelJob(jobId: string): Promise<JobResource> {
    let job = await this.repository.getJob(jobId);
    if (!job) throw new ControlPlaneError(404, 'Job was not found');
    if (job.status === 'cancelled') return job;
    if (job.status === 'pending' || job.status === 'incomplete' && job.nextAttemptAt !== undefined) {
      if (await this.repository.cancelQueuedJob(jobId)) {
        const cancelledAt = new Date();
        this.notify();
        const cancelled = await this.repository.getJob(jobId);
        if (!cancelled) throw new ControlPlaneError(404, 'Job was not found');
        if (cancelled.triggeredBy !== 'manual' || cancelled.startedAt !== undefined) {
          await this.updateNextRunAt(cancelled.connectionId, cancelledAt);
        }
        return cancelled;
      }
      job = await this.repository.getJob(jobId);
      if (!job) throw new ControlPlaneError(404, 'Job was not found');
      if (job.status === 'cancelled') return job;
    }
    if (job.status !== 'running') {
      throw new ControlPlaneError(409, 'Only an active job can be cancelled');
    }

    const requestCancellation = this.repository.requestJobCancellation;
    if (!requestCancellation && !this.activeJobs.has(jobId)) {
      throw new ControlPlaneError(409, 'The running job cannot be cancelled by this worker');
    }
    const requested = requestCancellation === undefined
      ? true
      : await requestCancellation.call(this.repository, jobId);
    if (!requested) {
      const current = await this.repository.getJob(jobId);
      if (!current) throw new ControlPlaneError(404, 'Job was not found');
      if (current.status === 'cancelled') return current;
      if (current.status !== 'running') throw new ControlPlaneError(409, 'Only an active job can be cancelled');
      if (current.cancelRequestedAt === undefined) {
        throw new ControlPlaneError(409, 'The job changed while cancellation was requested. Try again.');
      }
    }

    const active = this.activeJobs.get(jobId);
    if (active) {
      active.controller.abort(new Error('Job cancellation was requested'));
    }

    const current = await this.repository.getJob(jobId);
    if (!current) throw new ControlPlaneError(404, 'Job was not found');
    return current.status === 'running' && requestCancellation === undefined
      ? { ...current, cancelRequestedAt: new Date().toISOString() }
      : current;
  }

  private async runWorker(): Promise<void> {
    while (this.accepting) {
      if (this.ownershipLost) {
        await new Promise<void>((resolve) => this.waiters.add(resolve));
        continue;
      }
      let claimedJob: ClaimedJob | undefined;
      const notificationVersion = this.notificationVersion;
      try {
        claimedJob = await this.repository.claimNextJob();
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        process.stderr.write('Could not claim a sync job: ' + message + '\n');
        await new Promise((resolve) => setTimeout(resolve, 1_000));
        continue;
      }
      if (!this.accepting || this.ownershipLost) {
        if (claimedJob) {
          try {
            if (!this.ownershipLost) await this.repository.returnUnstartedJob(claimedJob);
          } catch (error) {
            const message = error instanceof Error ? error.message : String(error);
            process.stderr.write('Could not return the unstarted job: ' + message + '\n');
          } finally {
            try {
              await this.repository.releaseJobClaim?.(claimedJob.job.jobId);
            } catch (error) {
              const message = error instanceof Error ? error.message : String(error);
              process.stderr.write('Could not release the job claim: ' + message + '\n');
            }
          }
        }
        continue;
      }
      if (!claimedJob) {
        if (notificationVersion !== this.notificationVersion) continue;
        await new Promise<void>((resolve) => this.waiters.add(resolve));
        continue;
      }
      try {
        await this.runJob(claimedJob);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        process.stderr.write('Sync job worker failed: ' + message + '\n');
      }
    }
  }

  private async runJob(claimedJob: ClaimedJob): Promise<void> {
    const controller = new AbortController();
    const completion = this.executeJob(claimedJob, controller);
    this.activeJobs.set(claimedJob.job.jobId, { controller });
    try {
      await completion;
    } finally {
      this.activeJobs.delete(claimedJob.job.jobId);
      try {
        await this.repository.releaseJobClaim?.(claimedJob.job.jobId);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        process.stderr.write('Could not release the job claim: ' + message + '\n');
      }
      this.notify();
    }
  }

  private async executeJob(claimedJob: ClaimedJob, controller: AbortController): Promise<void> {
    const { job, retryState } = claimedJob;
    const attemptNumber = (job.attempts?.at(-1)?.attemptNumber ?? 0) + 1;
    let terminal = false;
    let completedAt: Date | undefined;

    if (!controller.signal.aborted && job.triggeredBy === 'recovery'
      && (retryState.completeFailures >= this.retryPolicy.maxCompleteFailures
        || retryState.partialFailures >= this.retryPolicy.maxPartialFailures)) {
      await this.repository.failJob(job.jobId, 'The worker stopped and the retry limit was reached');
      await this.updateNextRunAt(job.connectionId, new Date(), job);
      return;
    }

    if (controller.signal.aborted) {
      if (!this.shuttingDown && !this.ownershipLost) {
        await this.repository.cancelJob(job.jobId);
        terminal = true;
      }
    } else {
      let attempt: Awaited<ReturnType<ControlPlaneRepository['startJobAttempt']>>;
      try {
        attempt = await this.repository.startJobAttempt(job.jobId, attemptNumber);
      } catch (error) {
        if (this.ownershipLost) throw error;
        const message = error instanceof Error ? error.message : String(error);
        process.stderr.write('Could not start a sync job attempt: ' + message + '\n');
        if (controller.signal.aborted || this.shuttingDown) {
          await this.repository.returnUnstartedJob(claimedJob, !this.shuttingDown);
        } else {
          const recordFailure = this.repository.recordUnstartedJobFailure;
          if (!recordFailure) throw error;
          const nextRetryState = nextJobRetryState(retryState, false);
          const nextAttemptAt = nextRetryState.completeFailures >= this.retryPolicy.maxCompleteFailures
            ? undefined
            : new Date(Date.now() + retryBackoff(this.retryPolicy, nextRetryState.successiveCompleteFailures)).toISOString();
          // The repository checks for a running attempt before changing the job. A lost commit response stays recoverable.
          await recordFailure.call(this.repository, job.jobId, {
            message: `Could not start a job attempt: ${message}`,
            retryState: nextRetryState,
            ...(nextAttemptAt === undefined ? {} : { nextAttemptAt }),
          });
        }
        if (job.jobType === 'sync' || job.jobType === 'refresh') {
          const returned = await this.repository.getJob(job.jobId);
          if (returned?.status === 'cancelled' || returned?.status === 'failed') {
            await this.updateNextRunAt(job.connectionId, new Date(), returned);
          }
        }
        return;
      }
      const timeoutError = new JobTimeoutError(this.jobTimeoutMs);
      let timedOut = false;
      let finalizing = false;
      const stopTimeout = startJobTimeout(this.jobTimeoutMs, () => {
        if (controller.signal.aborted) return;
        timedOut = true;
        controller.abort(timeoutError);
      });
      try {
        controller.signal.throwIfAborted();
        const requested = await this.repository.getRequestedCancellationJobIds?.([job.jobId]);
        if (requested?.includes(job.jobId)) {
          controller.abort(new Error('Job cancellation was requested'));
        }
        controller.signal.throwIfAborted();
        const result = job.jobType === 'clear' || job.jobType === 'reset'
          ? await this.service.runClear(job, controller.signal, attemptNumber)
          : await this.service.runSync(job, controller.signal, attemptNumber);
        const attemptProgress = progressFromResult(result);
        if (controller.signal.aborted && (this.shuttingDown || this.ownershipLost)) {
          await this.repository.finishJobAttempt(
            job.jobId,
            attemptNumber,
            'failed',
            attemptProgress,
            this.shuttingDown ? workerStoppedMessage : workerOwnershipLostMessage,
          );
        } else if (timedOut) {
          throw new SyncAttemptError(timeoutError.message, attemptProgress, 'transient_error');
        } else if (controller.signal.aborted) {
          await this.repository.cancelJob(job.jobId, { attemptNumber, progress: attemptProgress });
          terminal = true;
        } else {
          const aggregate = progressFromAttempts(job.attempts ?? []);
          addProgress(aggregate, attemptProgress);
          finalizing = true;
          await this.repository.completeJob(job.jobId, {
            ...result,
            ...aggregate,
            startedAt: job.startedAt ?? attempt.startedAt,
          }, { attemptNumber, progress: attemptProgress });
          completedAt = new Date(result.completedAt);
          terminal = true;
        }
      } catch (error) {
        if (finalizing) throw error;
        const progress = progressFromError(error);
        if (controller.signal.aborted && (this.shuttingDown || this.ownershipLost)) {
          await this.repository.finishJobAttempt(
            job.jobId,
            attemptNumber,
            'failed',
            progress,
            this.shuttingDown ? workerStoppedMessage : workerOwnershipLostMessage,
          );
          return;
        }
        if (controller.signal.aborted && !timedOut) {
          await this.repository.cancelJob(job.jobId, { attemptNumber, progress });
          terminal = true;
        } else {
          const effectiveError = timedOut ? timeoutError : error;
          const message = effectiveError instanceof Error ? effectiveError.message : String(effectiveError);
          const failureType = timedOut ? 'transient_error' : failureTypeFromError(error);
          const completion = { attemptNumber, progress, ...(failureType === undefined ? {} : { failureType }) };

          const partialFailure = progress.recordsCommitted > 0 || progress.recordsRejected > 0;
          const nextRetryState = nextJobRetryState(retryState, partialFailure);
          const failureCount = partialFailure
            ? nextRetryState.partialFailures
            : nextRetryState.completeFailures;
          const failureLimit = partialFailure
            ? this.retryPolicy.maxPartialFailures
            : this.retryPolicy.maxCompleteFailures;

          if (failureType === 'config_error' || failureCount >= failureLimit) {
            await this.repository.failJob(job.jobId, message, completion);
            terminal = true;
          } else {
            const backoffMs = partialFailure
              ? 0
              : retryBackoff(this.retryPolicy, nextRetryState.successiveCompleteFailures);
            const nextAttemptAt = new Date(Date.now() + backoffMs).toISOString();
            await this.repository.scheduleJobRetry(
              job.jobId,
              nextRetryState,
              nextAttemptAt,
              message,
              attemptNumber,
              completion,
            );
            const updatedJob = await this.repository.getJob(job.jobId);
            const cancelled = updatedJob?.status === 'cancelled';
            if (!cancelled) return;
            completedAt = new Date();
            terminal = true;
          }
        }
      } finally {
        stopTimeout();
      }
    }

    if (terminal && (job.jobType === 'sync' || job.jobType === 'refresh')) {
      await this.updateNextRunAt(job.connectionId, completedAt ?? new Date(), job);
    }
  }

  private async updateNextRunAt(connectionId: string, completedAt: Date, job?: JobResource): Promise<void> {
    try {
      const finished = job?.startedAt === undefined ? undefined : await this.repository.getJob(job.jobId);
      const startedAt = finished !== undefined && finished.status !== 'cancelled' && job?.startedAt !== undefined
        ? new Date(job.startedAt) : undefined;
      await this.repository.rescheduleConnection(connectionId, completedAt, startedAt);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      process.stderr.write('Could not update the next sync time: ' + message + '\n');
    }
  }

  private enqueueDueSchedules(): void {
    if (this.shuttingDown || this.ownershipLost || this.scheduleDispatch) return;
    this.scheduleDispatch = this.performScheduleDispatch().finally(() => {
      this.scheduleDispatch = undefined;
    });
  }

  private async performScheduleDispatch(): Promise<void> {
    try {
      await this.repository.claimDueSchedules(new Date().toISOString(), 100);
      this.notify();
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      process.stderr.write('Could not enqueue scheduled syncs: ' + message + '\n');
    }
  }

  private dispatchRequestedCancellations(): void {
    if (this.shuttingDown || this.cancellationDispatch || this.activeJobs.size === 0) return;
    this.cancellationDispatch = this.checkRequestedCancellations().finally(() => {
      this.cancellationDispatch = undefined;
    });
  }

  private async checkRequestedCancellations(): Promise<void> {
    try {
      const getRequestedCancellations = this.repository.getRequestedCancellationJobIds;
      const jobIds = getRequestedCancellations === undefined
        ? []
        : await getRequestedCancellations.call(this.repository, [...this.activeJobs.keys()]);
      for (const jobId of jobIds) this.activeJobs.get(jobId)?.controller.abort(new Error('Job cancellation was requested'));
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      process.stderr.write('Could not check job cancellation requests: ' + message + '\n');
    }
  }

  private verifyWorkerOwnership(): void {
    if (this.shuttingDown || this.ownershipDispatch) return;
    this.ownershipDispatch = this.performWorkerOwnershipCheck()
      .catch((error: unknown) => {
        const message = error instanceof Error ? error.message : String(error);
        process.stderr.write('Could not verify worker ownership: ' + message + '\n');
      })
      .finally(() => {
        this.ownershipDispatch = undefined;
      });
  }

  private async performWorkerOwnershipCheck(): Promise<void> {
    const verifyOwnership = this.repository.verifyWorkerOwnership;
    if (!this.ownershipLost) {
      if (verifyOwnership === undefined) return;
      try {
        if (await verifyOwnership.call(this.repository) && !this.ownershipLost) return;
      } catch (error) {
        this.handleOwnershipLost(false);
        throw error;
      }
    }
    if (!this.ownershipLost) this.handleOwnershipLost();
    if (this.shuttingDown || this.activeJobs.size > 0) return;
    await this.notificationDispatch;
    if (this.shuttingDown || this.activeJobs.size > 0) return;
    const version = this.ownershipVersion;
    const reacquired = await this.repository.acquireWorkerOwnership(this.ownershipId);
    if (!reacquired || version !== this.ownershipVersion) return;
    this.ownsRepository = true;
    if (this.shuttingDown) {
      this.ownershipLost = false;
      return;
    }
    await this.repository.recoverRunningJobs();
    if (version !== this.ownershipVersion || !this.ownsRepository) return;
    this.ownershipController = new AbortController();
    this.ownershipLost = false;
    this.notify();
  }

  private handleOwnershipLost(confirmed = true): void {
    const wasLost = this.ownershipLost;
    if (confirmed) this.ownsRepository = false;
    this.ownershipLost = true;
    this.ownershipVersion++;
    const error = new Error('The worker lost its ownership connection');
    this.ownershipController.abort(error);
    for (const active of this.activeJobs.values()) active.controller.abort(error);
    if (!wasLost && this.activeJobs.size > 0) {
      process.stderr.write('The worker lost its ownership connection; active syncs are stopping.\n');
    }
  }

  private async recoverOrphanedJobs(): Promise<void> {
    if (this.shuttingDown || this.ownershipLost || this.recoveryDispatch) return;
    const recoverOrphans = this.repository.recoverOrphanedJobs;
    this.recoveryDispatch = Promise.resolve()
      .then(() => recoverOrphans?.call(this.repository))
      .then(() => this.notify())
      .catch((error: unknown) => {
        const message = error instanceof Error ? error.message : String(error);
        process.stderr.write('Could not recover interrupted jobs: ' + message + '\n');
      })
      .finally(() => {
        this.recoveryDispatch = undefined;
      });
    await this.recoveryDispatch;
  }

  private dispatchWebhookDeliveries(): void {
    if (this.shuttingDown || this.ownershipLost || this.notificationDispatch) return;
    this.notificationDispatch = this.deliverWebhookBatch()
      .catch((error: unknown) => {
        const message = error instanceof Error ? error.message : 'unknown error';
        process.stderr.write('Could not process webhook notifications: ' + message + '\n');
      })
      .finally(() => {
        this.notificationDispatch = undefined;
      });
  }

  private async deliverWebhookBatch(): Promise<void> {
    const deliveries = await this.repository.claimWebhookDeliveries(new Date().toISOString(), 8);
    const results = await Promise.allSettled(deliveries.map(async (delivery) => {
      let dispatcher: Awaited<ReturnType<typeof createPublicWebhookDispatcher>> | undefined;
      const signal = AbortSignal.any([AbortSignal.timeout(10_000), this.ownershipController.signal]);
      try {
        try {
          if (!this.allowPrivateWebhookTargets) {
            dispatcher = await createPublicWebhookDispatcher(delivery.url, signal);
          }
          const response = await fetch(delivery.url, {
            method: 'POST',
            headers: {
              'content-type': 'application/json',
              'x-airbyte-event-id': delivery.deliveryId,
              'x-airbyte-event-type': String(delivery.payload.notificationType ?? 'unknown'),
            },
            body: JSON.stringify(delivery.payload),
            redirect: 'error',
            signal,
            ...(dispatcher === undefined ? {} : { dispatcher }),
          });
          const status = response.status;
          await response.body?.cancel().catch(() => undefined);
          if (!response.ok) throw new Error(`HTTP ${status}`);
        } catch (error) {
          if (this.ownershipLost) throw error;
          const blockedTarget = error instanceof WebhookTargetPolicyError;
          const status = error instanceof Error && /^HTTP \d+$/u.test(error.message)
            ? error.message.slice(5)
            : undefined;
          const message = blockedTarget
            ? error.message
            : status === undefined
            ? 'Webhook request failed'
            : `Webhook endpoint returned HTTP ${status}`;
          const backoffMs = webhookRetryBackoff(delivery.attemptCount);
          process.stderr.write(
            `Webhook delivery ${delivery.deliveryId} attempt ${delivery.attemptCount} failed: ${message}\n`,
          );
          await this.repository.retryWebhookDelivery(
            delivery.deliveryId,
            new Date(Date.now() + backoffMs).toISOString(),
            message,
            blockedTarget || delivery.attemptCount >= 12,
          );
          return;
        }
        await this.repository.completeWebhookDelivery(delivery.deliveryId);
      } finally {
        await dispatcher?.close();
      }
    }));
    const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
    if (failure !== undefined) throw failure.reason;
  }
}

function resolveRetryPolicy(policy: Partial<JobRetryPolicy> | undefined): JobRetryPolicy {
  const resolved: JobRetryPolicy = {
    maxCompleteFailures: policy?.maxCompleteFailures ?? defaultRetryPolicy.maxCompleteFailures,
    maxPartialFailures: policy?.maxPartialFailures ?? defaultRetryPolicy.maxPartialFailures,
    completeFailureBackoffMs: [
      ...(policy?.completeFailureBackoffMs ?? defaultRetryPolicy.completeFailureBackoffMs),
    ],
  };
  if (!Number.isSafeInteger(resolved.maxCompleteFailures) || resolved.maxCompleteFailures < 1) {
    throw new TypeError('maxCompleteFailures must be a positive safe integer');
  }
  if (!Number.isSafeInteger(resolved.maxPartialFailures) || resolved.maxPartialFailures < 1) {
    throw new TypeError('maxPartialFailures must be a positive safe integer');
  }
  if (resolved.completeFailureBackoffMs.some((delay) => !Number.isSafeInteger(delay) || delay < 0)) {
    throw new TypeError('completeFailureBackoffMs must contain non-negative safe integer delays');
  }
  if (resolved.completeFailureBackoffMs.some((delay) => delay > maximumDateTimestampMs - Date.now())) {
    throw new TypeError('completeFailureBackoffMs delays must fit within the supported date range');
  }
  return resolved;
}

class JobTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`The job attempt exceeded its ${timeoutMs} ms runtime limit`);
    this.name = 'JobTimeoutError';
  }
}

function startJobTimeout(timeoutMs: number, onTimeout: () => void): () => void {
  const deadline = performance.now() + timeoutMs;
  let stopped = false;
  let timer: NodeJS.Timeout | undefined;
  const scheduleNext = (): void => {
    if (stopped) return;
    const remaining = deadline - performance.now();
    if (remaining <= 0) {
      stopped = true;
      onTimeout();
      return;
    }
    timer = setTimeout(scheduleNext, Math.min(remaining, maximumTimerDelayMs));
    timer.unref();
  };
  scheduleNext();
  return () => {
    stopped = true;
    if (timer) clearTimeout(timer);
  };
}

function emptyProgress(): SyncProgress {
  return {
    recordsCommitted: 0,
    recordsRejected: 0,
    recordsRead: 0,
    recordsPassedToDestination: 0,
    checkpointsCommitted: 0,
  };
}

function progressFromResult(result: SyncResult): SyncProgress {
  return {
    ...(result.recordCountsScope === undefined ? {} : { recordCountsScope: result.recordCountsScope }),
    recordsCommitted: result.recordsCommitted,
    recordsRejected: result.recordsRejected,
    recordsRead: result.recordsRead,
    recordsPassedToDestination: result.recordsPassedToDestination,
    checkpointsCommitted: result.checkpointsCommitted,
  };
}

function progressFromAttempts(attempts: NonNullable<JobResource['attempts']>): SyncProgress {
  const progress = emptyProgress();
  for (const attempt of attempts) addProgress(progress, attempt);
  return progress;
}

function progressFromError(error: unknown): SyncProgress {
  return error instanceof SyncAttemptError ? error.progress : emptyProgress();
}

function failureTypeFromError(error: unknown): AirbyteFailureType | undefined {
  if (error instanceof ConfigurationError) return 'config_error';
  if (error instanceof SyncAttemptError || error instanceof Error && 'failureType' in error) {
    const failureType = error.failureType;
    if (failureType === 'system_error' || failureType === 'config_error' || failureType === 'transient_error') {
      return failureType;
    }
  }
  if (error instanceof ControlPlaneError && error.statusCode >= 400 && error.statusCode < 500) {
    return 'config_error';
  }
  return undefined;
}

function addProgress(target: SyncProgress, addition: SyncProgress): void {
  if (addition.recordCountsScope !== undefined) target.recordCountsScope = addition.recordCountsScope;
  target.recordsCommitted += addition.recordsCommitted;
  target.recordsRejected += addition.recordsRejected;
  target.recordsRead += addition.recordsRead;
  target.recordsPassedToDestination += addition.recordsPassedToDestination;
  target.checkpointsCommitted += addition.checkpointsCommitted;
}

function retryBackoff(policy: JobRetryPolicy, successiveCompleteFailures: number): number {
  if (policy.completeFailureBackoffMs.length === 0) return 0;
  const index = Math.min(successiveCompleteFailures - 1, policy.completeFailureBackoffMs.length - 1);
  return policy.completeFailureBackoffMs[index] ?? 0;
}

function webhookRetryBackoff(attemptCount: number): number {
  const delays = [10_000, 30_000, 60_000, 300_000, 900_000, 3_600_000];
  return delays[Math.min(Math.max(0, attemptCount - 1), delays.length - 1)] ?? 3_600_000;
}

