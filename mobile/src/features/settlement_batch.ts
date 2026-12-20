/**
 * Resumable mobile settlement batch runner (#1738).
 *
 * The runner plans a batch with `contracts/escrow/settlement_batch`, settles
 * items strictly in plan order through an injected transport, and persists a
 * verified checkpoint after every terminal item outcome. A crash, network
 * failure or background pause leaves the last saved checkpoint intact; the
 * next `resume(batchId)` continues at the next item with deterministic
 * per-item idempotency keys, so a server that already processed an item can
 * safely acknowledge it again.
 */
import {
  SettlementBatchError,
  computeSettlementItemIdempotencyKey,
  createSettlementBatchEvents,
  createSettlementBatchPlan,
  createSettlementBatchProgress,
  decodeSettlementBatchState,
  encodeSettlementBatchState,
  recordSettlementOutcome,
  type SettlementBatchEvent,
  type SettlementBatchEvents,
  type SettlementBatchItem,
  type SettlementBatchPlan,
  type SettlementBatchProgress,
  type SettlementBatchState,
  type SettlementOutcomeStatus,
} from '../../../contracts/escrow/settlement_batch/index';

export type { SettlementBatchEvents };

export interface SettlementBatchTransportRequest {
  batchId: string;
  batchDigest: string;
  item: SettlementBatchItem;
  seq: number;
  idempotencyKey: string;
}

export type SettlementBatchTransportResponse =
  | { status: 'settled'; receiptId: string }
  | { status: 'rejected'; reason: string };

export interface SettlementBatchTransport {
  settleItem(request: SettlementBatchTransportRequest): Promise<SettlementBatchTransportResponse>;
}

export interface SettlementBatchStorage {
  load(key: string): Promise<string | null>;
  save(key: string, value: string): Promise<void>;
  remove(key: string): Promise<void>;
}

export function createMemorySettlementBatchStorage(): SettlementBatchStorage {
  const values = new Map<string, string>();
  return {
    async load(key) {
      return values.get(key) ?? null;
    },
    async save(key, value) {
      values.set(key, value);
    },
    async remove(key) {
      values.delete(key);
    },
  };
}

export interface SettlementBatchRunnerOptions {
  accountId: string;
  transport: SettlementBatchTransport;
  storage?: SettlementBatchStorage;
  events?: SettlementBatchEvents;
  /** Unix seconds; defaults to `Math.floor(Date.now() / 1000)`. */
  nowSeconds?: () => number;
  /** Optional chunk size so long batches can yield between runs. */
  maxItemsPerRun?: number;
}

export interface SettlementBatchRunResult {
  batchId: string;
  batchDigest: string;
  status: 'completed' | 'paused';
  progress: SettlementBatchProgress;
  processed: number;
  settled: number;
  rejected: number;
}

export type SettlementBatchRunErrorCode =
  | 'INVALID_OPTIONS'
  | 'INVALID_BATCH_ID'
  | 'PROGRESS_NOT_FOUND'
  | 'RESUME_CONFLICT'
  | 'CORRUPT_PROGRESS'
  | 'ACCOUNT_MISMATCH'
  | 'RUN_IN_PROGRESS'
  | 'TRANSPORT_FAILED'
  | 'INVALID_TRANSPORT_RESPONSE'
  | 'PERSISTENCE_FAILED';

export class SettlementBatchRunError extends Error {
  readonly code: SettlementBatchRunErrorCode;
  readonly details?: Readonly<Record<string, unknown>>;

  constructor(code: SettlementBatchRunErrorCode, message: string, details?: Record<string, unknown>) {
    super(message);
    this.name = 'SettlementBatchRunError';
    this.code = code;
    if (details !== undefined) this.details = Object.freeze({ ...details });
  }
}

const ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

export function settlementBatchStorageKey(accountId: string, batchId: string): string {
  return `settlement_batch:v1:${accountId}:${batchId}`;
}

export class SettlementBatchRunner {
  private readonly accountId: string;
  private readonly transport: SettlementBatchTransport;
  private readonly storage: SettlementBatchStorage;
  private readonly events: SettlementBatchEvents;
  private readonly nowSeconds: () => number;
  private readonly maxItemsPerRun: number | null;
  private readonly active = new Set<string>();

  constructor(options: SettlementBatchRunnerOptions) {
    if (!isRecord(options)) throw new SettlementBatchRunError('INVALID_OPTIONS', 'runner options are required');
    if (typeof options.accountId !== 'string' || !ID.test(options.accountId)) {
      throw new SettlementBatchRunError('INVALID_OPTIONS', 'accountId is invalid');
    }
    if (typeof options.transport?.settleItem !== 'function') {
      throw new SettlementBatchRunError('INVALID_OPTIONS', 'transport.settleItem is required');
    }
    if (
      options.maxItemsPerRun !== undefined &&
      (!Number.isSafeInteger(options.maxItemsPerRun) || options.maxItemsPerRun < 1)
    ) {
      throw new SettlementBatchRunError('INVALID_OPTIONS', 'maxItemsPerRun must be a positive integer');
    }
    this.accountId = options.accountId;
    this.transport = options.transport;
    this.storage = options.storage ?? createMemorySettlementBatchStorage();
    this.events = options.events ?? createSettlementBatchEvents();
    this.nowSeconds = options.nowSeconds ?? (() => Math.floor(Date.now() / 1000));
    this.maxItemsPerRun = options.maxItemsPerRun ?? null;
  }

  /**
   * Plan a batch and either start fresh or resume an existing compatible
   * checkpoint for the same account and batch. A stored checkpoint for the
   * same batch id with different contents is refused as `RESUME_CONFLICT`.
   */
  async start(batch: unknown): Promise<SettlementBatchRunResult> {
    const plan = await createSettlementBatchPlan(batch, { events: this.events });
    if (plan.accountId !== this.accountId) {
      throw new SettlementBatchRunError('ACCOUNT_MISMATCH', 'batch belongs to a different account');
    }
    const storageKey = settlementBatchStorageKey(this.accountId, plan.batchId);
    return this.withLock(storageKey, async () => {
      const stored = await this.load(storageKey);
      if (stored === null) {
        const progress = await createSettlementBatchProgress(plan);
        await this.persist(storageKey, plan, progress);
        this.events.emit({
          name: 'settlement_batch.started',
          batchId: plan.batchId,
          batchDigest: plan.digest,
          completed: progress.completed,
          total: progress.total,
        });
        return this.execute(plan, progress);
      }
      const state = await this.decode(stored);
      this.assertAccount(state);
      if (state.plan.digest !== plan.digest || state.plan.batchId !== plan.batchId) {
        throw new SettlementBatchRunError(
          'RESUME_CONFLICT',
          'stored progress belongs to a different settlement batch',
          { batchId: plan.batchId, storedDigest: state.plan.digest, batchDigest: plan.digest },
        );
      }
      this.events.emit({
        name: 'settlement_batch.resumed',
        batchId: state.plan.batchId,
        batchDigest: state.plan.digest,
        completed: state.progress.completed,
        total: state.progress.total,
      });
      return this.execute(state.plan, state.progress);
    });
  }

  /**
   * Continue the saved checkpoint for `batchId`. Throws `PROGRESS_NOT_FOUND`
   * when nothing was persisted and `CORRUPT_PROGRESS` if the saved state does
   * not verify.
   */
  async resume(batchId: string): Promise<SettlementBatchRunResult> {
    this.assertBatchId(batchId);
    const storageKey = settlementBatchStorageKey(this.accountId, batchId);
    return this.withLock(storageKey, async () => {
      const stored = await this.load(storageKey);
      if (stored === null) {
        throw new SettlementBatchRunError('PROGRESS_NOT_FOUND', 'no saved settlement progress for this batch', {
          batchId,
        });
      }
      const state = await this.decode(stored);
      this.assertAccount(state);
      if (state.plan.batchId !== batchId) {
        throw new SettlementBatchRunError('CORRUPT_PROGRESS', 'saved progress belongs to another batch');
      }
      this.events.emit({
        name: 'settlement_batch.resumed',
        batchId: state.plan.batchId,
        batchDigest: state.plan.digest,
        completed: state.progress.completed,
        total: state.progress.total,
      });
      return this.execute(state.plan, state.progress);
    });
  }

  /** Read and verify the saved progress for a batch without settling anything. */
  async getProgress(batchId: string): Promise<SettlementBatchProgress | null> {
    this.assertBatchId(batchId);
    const storageKey = settlementBatchStorageKey(this.accountId, batchId);
    const stored = await this.load(storageKey);
    if (stored === null) return null;
    const state = await this.decode(stored);
    this.assertAccount(state);
    if (state.plan.batchId !== batchId) {
      throw new SettlementBatchRunError('CORRUPT_PROGRESS', 'saved progress belongs to another batch');
    }
    return state.progress;
  }

  /** Remove saved progress (for example after the user dismisses a completed batch). */
  async clear(batchId: string): Promise<void> {
    this.assertBatchId(batchId);
    const storageKey = settlementBatchStorageKey(this.accountId, batchId);
    try {
      await this.storage.remove(storageKey);
    } catch {
      throw new SettlementBatchRunError('PERSISTENCE_FAILED', 'could not remove settlement progress', { batchId });
    }
  }

  private assertBatchId(batchId: string): void {
    if (typeof batchId !== 'string' || !ID.test(batchId)) {
      throw new SettlementBatchRunError('INVALID_BATCH_ID', 'batchId is invalid');
    }
  }

  private assertAccount(state: SettlementBatchState): void {
    if (state.plan.accountId !== this.accountId || state.progress.accountId !== this.accountId) {
      throw new SettlementBatchRunError('ACCOUNT_MISMATCH', 'saved settlement progress belongs to another account');
    }
  }

  private async load(storageKey: string): Promise<string | null> {
    try {
      return await this.storage.load(storageKey);
    } catch {
      throw new SettlementBatchRunError('PERSISTENCE_FAILED', 'could not read settlement progress');
    }
  }

  private async persist(storageKey: string, plan: SettlementBatchPlan, progress: SettlementBatchProgress): Promise<void> {
    try {
      const encoded = await encodeSettlementBatchState(plan, progress);
      await this.storage.save(storageKey, encoded);
    } catch {
      throw new SettlementBatchRunError('PERSISTENCE_FAILED', 'could not save settlement progress');
    }
  }

  private async decode(encoded: string): Promise<SettlementBatchState> {
    try {
      return await decodeSettlementBatchState(encoded);
    } catch (error) {
      if (error instanceof SettlementBatchError) {
        throw new SettlementBatchRunError('CORRUPT_PROGRESS', error.message, {
          ...(error.details?.reasons !== undefined ? { reasons: error.details.reasons } : {}),
        });
      }
      throw new SettlementBatchRunError('CORRUPT_PROGRESS', 'saved settlement progress is corrupt');
    }
  }

  private async withLock<T>(storageKey: string, action: () => Promise<T>): Promise<T> {
    if (this.active.has(storageKey)) {
      throw new SettlementBatchRunError('RUN_IN_PROGRESS', 'settlement batch is already running');
    }
    this.active.add(storageKey);
    try {
      return await action();
    } finally {
      this.active.delete(storageKey);
    }
  }

  private counts(progress: SettlementBatchProgress): { settled: number; rejected: number } {
    const settled = progress.outcomes.filter((outcome) => outcome.status === 'settled').length;
    return { settled, rejected: progress.outcomes.length - settled };
  }

  private pause(reason: string, plan: SettlementBatchPlan, progress: SettlementBatchProgress, processed: number): SettlementBatchRunResult {
    this.events.emit({
      name: 'settlement_batch.paused',
      batchId: plan.batchId,
      batchDigest: plan.digest,
      reason,
      completed: progress.completed,
      total: progress.total,
      processed,
    });
    return Object.freeze({
      batchId: plan.batchId,
      batchDigest: plan.digest,
      status: 'paused',
      progress,
      processed,
      ...this.counts(progress),
    });
  }

  private async execute(plan: SettlementBatchPlan, initial: SettlementBatchProgress): Promise<SettlementBatchRunResult> {
    let progress = initial;
    let processed = 0;
    const storageKey = settlementBatchStorageKey(this.accountId, plan.batchId);

    while (progress.status === 'open') {
      if (this.maxItemsPerRun !== null && processed >= this.maxItemsPerRun) {
        return this.pause('chunk_limit', plan, progress, processed);
      }
      const seq = progress.completed;
      const item = plan.items[seq];
      if (item === undefined) {
        throw new SettlementBatchRunError('CORRUPT_PROGRESS', 'progress points past the end of the batch');
      }
      const idempotencyKey = await computeSettlementItemIdempotencyKey(plan, item.itemId);
      let response: SettlementBatchTransportResponse;
      try {
        response = await this.transport.settleItem({
          batchId: plan.batchId,
          batchDigest: plan.digest,
          item,
          seq,
          idempotencyKey,
        });
      } catch {
        this.events.emit({
          name: 'settlement_batch.paused',
          batchId: plan.batchId,
          batchDigest: plan.digest,
          reason: 'transport_failed',
          completed: progress.completed,
          total: progress.total,
          processed,
        });
        throw new SettlementBatchRunError(
          'TRANSPORT_FAILED',
          'settlement transport failed; saved progress can be resumed',
          { batchId: plan.batchId, itemId: item.itemId, seq },
        );
      }

      const responseStatus = isRecord(response) ? response.status : undefined;
      if (responseStatus !== 'settled' && responseStatus !== 'rejected') {
        this.events.emit({
          name: 'settlement_batch.paused',
          batchId: plan.batchId,
          batchDigest: plan.digest,
          reason: 'invalid_transport_response',
          completed: progress.completed,
          total: progress.total,
          processed,
        });
        throw new SettlementBatchRunError('INVALID_TRANSPORT_RESPONSE', 'transport returned an unknown settlement status', {
          batchId: plan.batchId,
          itemId: item.itemId,
          seq,
        });
      }

      const last = progress.outcomes[progress.outcomes.length - 1];
      const lastAt = last?.recordedAt ?? 0;
      const reportedNow = this.nowSeconds();
      const at = Number.isSafeInteger(reportedNow) && reportedNow >= 0 ? Math.max(reportedNow, lastAt) : lastAt;
      let next: SettlementBatchProgress;
      try {
        const recorded = await recordSettlementOutcome(
          plan,
          progress,
          {
            itemId: item.itemId,
            status: responseStatus as SettlementOutcomeStatus,
            ...(responseStatus === 'settled'
              ? { receiptId: (response as { receiptId?: unknown }).receiptId }
              : { reason: (response as { reason?: unknown }).reason }),
            at,
          },
          { events: this.events },
        );
        next = recorded.progress;
      } catch (error) {
        if (error instanceof SettlementBatchError && error.code === 'INVALID_OUTCOME') {
          this.events.emit({
            name: 'settlement_batch.paused',
            batchId: plan.batchId,
            batchDigest: plan.digest,
            reason: 'invalid_transport_response',
            completed: progress.completed,
            total: progress.total,
            processed,
          });
          throw new SettlementBatchRunError('INVALID_TRANSPORT_RESPONSE', 'transport returned an invalid settlement outcome', {
            batchId: plan.batchId,
            itemId: item.itemId,
            seq,
          });
        }
        throw error;
      }
      try {
        await this.persist(storageKey, plan, next);
      } catch (error) {
        this.events.emit({
          name: 'settlement_batch.paused',
          batchId: plan.batchId,
          batchDigest: plan.digest,
          reason: 'persistence_failed',
          completed: progress.completed,
          total: progress.total,
          processed,
        });
        throw error;
      }
      progress = next;
      processed += 1;
    }

    this.events.emit({
      name: 'settlement_batch.completed',
      batchId: plan.batchId,
      batchDigest: plan.digest,
      completed: progress.completed,
      total: progress.total,
      processed,
    });
    return Object.freeze({
      batchId: plan.batchId,
      batchDigest: plan.digest,
      status: 'completed',
      progress,
      processed,
      ...this.counts(progress),
    });
  }
}

export type { SettlementBatchEvent };
