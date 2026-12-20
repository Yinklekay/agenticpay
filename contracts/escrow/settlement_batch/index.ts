/**
 * Deterministic escrow settlement batches with resumable progress (#1738).
 *
 * A batch is a validated, sorted list of escrow settlement items bound to one
 * account and a SHA-256 plan digest. Execution appends one terminal outcome per
 * item in plan order to a hash-chained journal: `settled` (with a rail receipt
 * id) or `rejected` (with a machine reason code). Recording is idempotent for
 * identical replays, refuses conflicting or out-of-order outcomes, and produces
 * a checkpoint digest so persisted progress can be verified after a restart.
 *
 * Everything hashes with Web Crypto so the same plan and progress verify in
 * Node, workers, browsers and React Native (with a Web Crypto polyfill).
 */

export const SETTLEMENT_BATCH_SCHEMA_VERSION = 1;
export const SETTLEMENT_BATCH_GENESIS_DIGEST = '0'.repeat(64);
export const MAX_SETTLEMENT_BATCH_ITEMS = 500;
const MAX_STATE_LENGTH = 1_000_000;

export interface SettlementBatchItem {
  itemId: string;
  escrowId: string;
  recipient: string;
  /** Positive integer minor units as a decimal string. */
  amountMinor: string;
  asset: string;
  memo?: string;
}

export interface SettlementBatchInput {
  batchId: string;
  accountId: string;
  items: unknown;
}

export interface SettlementBatchPlan {
  schemaVersion: 1;
  batchId: string;
  accountId: string;
  items: readonly SettlementBatchItem[];
  total: number;
  digest: string;
}

export type SettlementOutcomeStatus = 'settled' | 'rejected';

export interface SettlementOutcomeInput {
  itemId: string;
  status: SettlementOutcomeStatus;
  receiptId?: string;
  reason?: string;
  /** Unix seconds; must not move backwards within a batch. */
  at: number;
}

export interface SettlementBatchOutcome {
  seq: number;
  itemId: string;
  status: SettlementOutcomeStatus;
  receiptId?: string;
  reason?: string;
  recordedAt: number;
  previousDigest: string;
  digest: string;
}

export type SettlementBatchStatus = 'open' | 'completed';

export interface SettlementBatchProgress {
  schemaVersion: 1;
  batchId: string;
  batchDigest: string;
  accountId: string;
  status: SettlementBatchStatus;
  outcomes: readonly SettlementBatchOutcome[];
  completed: number;
  total: number;
  nextItemId: string | null;
  headDigest: string;
  checkpointDigest: string;
}

export interface SettlementBatchState {
  plan: SettlementBatchPlan;
  progress: SettlementBatchProgress;
}

export interface RecordSettlementOutcomeResult {
  progress: SettlementBatchProgress;
  outcome: SettlementBatchOutcome;
  /** False when the same outcome was already recorded (idempotent replay). */
  applied: boolean;
}

export type SettlementBatchProgressIssue =
  | 'invalid_plan'
  | 'invalid_progress'
  | 'batch_mismatch'
  | 'digest_mismatch'
  | 'account_mismatch'
  | 'total_mismatch'
  | 'outcome_invalid'
  | 'sequence_invalid'
  | 'chain_invalid'
  | 'next_item_mismatch'
  | 'status_mismatch'
  | 'checkpoint_digest_mismatch';

export interface SettlementBatchProgressVerification {
  valid: boolean;
  reasons: readonly SettlementBatchProgressIssue[];
  completed: number;
  total: number;
  nextItemId: string | null;
}

export type SettlementBatchErrorCode =
  | 'INVALID_BATCH'
  | 'INVALID_OUTCOME'
  | 'PLAN_MISMATCH'
  | 'OUT_OF_ORDER'
  | 'OUTCOME_CONFLICT'
  | 'INVALID_PROGRESS'
  | 'CORRUPT_STATE';

export class SettlementBatchError extends Error {
  readonly code: SettlementBatchErrorCode;
  readonly details?: Readonly<Record<string, unknown>>;

  constructor(code: SettlementBatchErrorCode, message: string, details?: Record<string, unknown>) {
    super(message);
    this.name = 'SettlementBatchError';
    this.code = code;
    if (details !== undefined) this.details = Object.freeze({ ...details });
  }
}

export type SettlementBatchEventName =
  | 'settlement_batch.planned'
  | 'settlement_batch.started'
  | 'settlement_batch.resumed'
  | 'settlement_batch.paused'
  | 'settlement_batch.completed'
  | 'settlement_batch.batch_rejected'
  | 'settlement_batch.outcome_recorded'
  | 'settlement_batch.outcome_replayed'
  | 'settlement_batch.outcome_rejected';

export interface SettlementBatchEvent {
  name: SettlementBatchEventName;
  batchId?: string;
  batchDigest?: string;
  itemId?: string;
  status?: string;
  reason?: string;
  completed?: number;
  total?: number;
  processed?: number;
}

export interface SettlementBatchEvents {
  emit(event: SettlementBatchEvent): void;
  snapshot(): Readonly<Record<string, number>>;
}

export function createSettlementBatchEvents(
  write: (line: string) => void = (line) => console.info(line),
): SettlementBatchEvents {
  const counters = new Map<string, number>();
  return {
    emit(event) {
      const suffix = event.status ?? event.reason;
      const key = suffix ? `${event.name}.${String(suffix).toLowerCase()}` : event.name;
      counters.set(key, (counters.get(key) ?? 0) + 1);
      try {
        const { name, ...fields } = event;
        write(JSON.stringify({ service: 'settlement-batch', event: name, ...fields }));
      } catch {
        // Observability must never break settlement.
      }
    },
    snapshot: () => Object.fromEntries(counters),
  };
}

export interface SettlementBatchEventOptions {
  events?: SettlementBatchEvents;
}

const ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const AMOUNT = /^[1-9][0-9]{0,37}$/;
const ASSET = /^[A-Za-z0-9]{1,12}$/;
const RECEIPT = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const REASON_CODE = /^[A-Z][A-Z0-9_]{2,63}$/;
const MAX_MEMO_LENGTH = 140;

const encoder = new TextEncoder();

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function hex(bytes: ArrayBuffer): string {
  return Array.from(new Uint8Array(bytes), (byte) => byte.toString(16).padStart(2, '0')).join('');
}

export async function sha256Hex(value: string): Promise<string> {
  return hex(await crypto.subtle.digest('SHA-256', encoder.encode(value)));
}

interface NormalizedBatch {
  batchId: string;
  accountId: string;
  items: readonly SettlementBatchItem[];
}

function buildNormalizedBatch(input: unknown): NormalizedBatch {
  if (!isRecord(input)) throw new SettlementBatchError('INVALID_BATCH', 'batch must be an object');
  if (typeof input.batchId !== 'string' || !ID.test(input.batchId)) {
    throw new SettlementBatchError('INVALID_BATCH', 'batchId is invalid');
  }
  if (typeof input.accountId !== 'string' || !ID.test(input.accountId)) {
    throw new SettlementBatchError('INVALID_BATCH', 'accountId is invalid');
  }
  if (!Array.isArray(input.items)) throw new SettlementBatchError('INVALID_BATCH', 'items must be an array');
  if (input.items.length === 0 || input.items.length > MAX_SETTLEMENT_BATCH_ITEMS) {
    throw new SettlementBatchError('INVALID_BATCH', `items must contain 1-${MAX_SETTLEMENT_BATCH_ITEMS} entries`);
  }
  const itemIds = new Set<string>();
  const escrowIds = new Set<string>();
  const items: SettlementBatchItem[] = [];
  for (const raw of input.items) {
    if (!isRecord(raw)) throw new SettlementBatchError('INVALID_BATCH', 'item must be an object');
    for (const field of ['itemId', 'escrowId', 'recipient'] as const) {
      if (typeof raw[field] !== 'string' || !ID.test(raw[field] as string)) {
        throw new SettlementBatchError('INVALID_BATCH', `${field} is invalid`);
      }
    }
    if (typeof raw.amountMinor !== 'string' || !AMOUNT.test(raw.amountMinor)) {
      throw new SettlementBatchError('INVALID_BATCH', 'amountMinor must be a positive integer string');
    }
    if (typeof raw.asset !== 'string' || !ASSET.test(raw.asset)) {
      throw new SettlementBatchError('INVALID_BATCH', 'asset is invalid');
    }
    if (raw.memo !== undefined && (typeof raw.memo !== 'string' || raw.memo.trim().length === 0 || raw.memo.length > MAX_MEMO_LENGTH)) {
      throw new SettlementBatchError('INVALID_BATCH', `memo must be a non-empty string of at most ${MAX_MEMO_LENGTH} characters`);
    }
    const itemId = raw.itemId as string;
    const escrowId = raw.escrowId as string;
    if (itemIds.has(itemId)) throw new SettlementBatchError('INVALID_BATCH', 'itemId must be unique within a batch');
    if (escrowIds.has(escrowId)) throw new SettlementBatchError('INVALID_BATCH', 'escrowId must be unique within a batch');
    itemIds.add(itemId);
    escrowIds.add(escrowId);
    items.push(
      Object.freeze({
        itemId,
        escrowId,
        recipient: raw.recipient as string,
        amountMinor: raw.amountMinor as string,
        asset: (raw.asset as string).toUpperCase(),
        ...(typeof raw.memo === 'string' ? { memo: raw.memo } : {}),
      }),
    );
  }
  items.sort((left, right) => (left.itemId < right.itemId ? -1 : left.itemId > right.itemId ? 1 : 0));
  return {
    batchId: input.batchId,
    accountId: input.accountId,
    items: Object.freeze(items),
  };
}

function planDigestPayload(batch: NormalizedBatch): string {
  return JSON.stringify({
    schemaVersion: SETTLEMENT_BATCH_SCHEMA_VERSION,
    batchId: batch.batchId,
    accountId: batch.accountId,
    items: batch.items.map((item) => ({
      itemId: item.itemId,
      escrowId: item.escrowId,
      recipient: item.recipient,
      amountMinor: item.amountMinor,
      asset: item.asset,
      memo: item.memo ?? null,
    })),
  });
}

function outcomeDigestPayload(
  batchId: string,
  batchDigest: string,
  outcome: Omit<SettlementBatchOutcome, 'digest'>,
): string {
  return JSON.stringify({
    schemaVersion: SETTLEMENT_BATCH_SCHEMA_VERSION,
    batchId,
    batchDigest,
    seq: outcome.seq,
    itemId: outcome.itemId,
    status: outcome.status,
    receiptId: outcome.receiptId ?? null,
    reason: outcome.reason ?? null,
    recordedAt: outcome.recordedAt,
    previousDigest: outcome.previousDigest,
  });
}

function checkpointDigestPayload(progress: {
  batchId: string;
  batchDigest: string;
  accountId: string;
  status: SettlementBatchStatus;
  outcomes: readonly SettlementBatchOutcome[];
  completed: number;
  total: number;
  nextItemId: string | null;
  headDigest: string;
}): string {
  return JSON.stringify({
    schemaVersion: SETTLEMENT_BATCH_SCHEMA_VERSION,
    batchId: progress.batchId,
    batchDigest: progress.batchDigest,
    accountId: progress.accountId,
    status: progress.status,
    completed: progress.completed,
    total: progress.total,
    nextItemId: progress.nextItemId,
    headDigest: progress.headDigest,
    outcomes: progress.outcomes.map((outcome) => ({
      seq: outcome.seq,
      itemId: outcome.itemId,
      status: outcome.status,
      receiptId: outcome.receiptId ?? null,
      reason: outcome.reason ?? null,
      recordedAt: outcome.recordedAt,
      previousDigest: outcome.previousDigest,
      digest: outcome.digest,
    })),
  });
}

/**
 * Validate and normalize a settlement batch. Items are sorted by `itemId`, so
 * the same set of items always produces the same plan digest regardless of
 * caller ordering. `asset` is normalized to upper case.
 */
export async function createSettlementBatchPlan(
  input: unknown,
  options: SettlementBatchEventOptions = {},
): Promise<SettlementBatchPlan> {
  let batch: NormalizedBatch;
  try {
    batch = buildNormalizedBatch(input);
  } catch (error) {
    options.events?.emit({ name: 'settlement_batch.batch_rejected', reason: 'invalid_batch' });
    throw error;
  }
  const digest = await sha256Hex(planDigestPayload(batch));
  const plan: SettlementBatchPlan = Object.freeze({
    schemaVersion: 1,
    batchId: batch.batchId,
    accountId: batch.accountId,
    items: batch.items,
    total: batch.items.length,
    digest,
  });
  options.events?.emit({
    name: 'settlement_batch.planned',
    batchId: plan.batchId,
    batchDigest: plan.digest,
    total: plan.total,
  });
  return plan;
}

function freezeOutcome(outcome: SettlementBatchOutcome): SettlementBatchOutcome {
  return Object.freeze({
    seq: outcome.seq,
    itemId: outcome.itemId,
    status: outcome.status,
    ...(outcome.receiptId !== undefined ? { receiptId: outcome.receiptId } : {}),
    ...(outcome.reason !== undefined ? { reason: outcome.reason } : {}),
    recordedAt: outcome.recordedAt,
    previousDigest: outcome.previousDigest,
    digest: outcome.digest,
  });
}

function freezeProgress(progress: SettlementBatchProgress): SettlementBatchProgress {
  return Object.freeze({
    schemaVersion: 1,
    batchId: progress.batchId,
    batchDigest: progress.batchDigest,
    accountId: progress.accountId,
    status: progress.status,
    outcomes: Object.freeze(
      progress.outcomes.map((outcome) => (Object.isFrozen(outcome) ? outcome : freezeOutcome(outcome))),
    ),
    completed: progress.completed,
    total: progress.total,
    nextItemId: progress.nextItemId,
    headDigest: progress.headDigest,
    checkpointDigest: progress.checkpointDigest,
  });
}

async function buildInitialProgress(plan: SettlementBatchPlan): Promise<SettlementBatchProgress> {
  const base = {
    schemaVersion: 1 as const,
    batchId: plan.batchId,
    batchDigest: plan.digest,
    accountId: plan.accountId,
    status: 'open' as const,
    outcomes: Object.freeze([]) as readonly SettlementBatchOutcome[],
    completed: 0,
    total: plan.total,
    nextItemId: plan.items[0]?.itemId ?? null,
    headDigest: SETTLEMENT_BATCH_GENESIS_DIGEST,
  };
  const checkpointDigest = await sha256Hex(checkpointDigestPayload(base));
  return freezeProgress({ ...base, checkpointDigest });
}

/** Create the empty progress checkpoint for a validated plan. */
export async function createSettlementBatchProgress(plan: SettlementBatchPlan): Promise<SettlementBatchProgress> {
  if (!isRecord(plan)) throw new SettlementBatchError('INVALID_PROGRESS', 'plan is invalid');
  let batch: NormalizedBatch;
  try {
    batch = buildNormalizedBatch({
      batchId: plan.batchId,
      accountId: plan.accountId,
      items: plan.items,
    });
  } catch {
    throw new SettlementBatchError('INVALID_PROGRESS', 'plan is invalid');
  }
  const digest = await sha256Hex(planDigestPayload(batch));
  if (digest !== plan.digest || plan.total !== batch.items.length) {
    throw new SettlementBatchError('INVALID_PROGRESS', 'plan digest does not match its contents');
  }
  return buildInitialProgress({ ...plan, items: batch.items, total: batch.items.length, digest });
}

function validateTerminalFields(status: unknown, receiptId: unknown, reason: unknown): string | null {
  if (status === 'settled') {
    if (typeof receiptId !== 'string' || !RECEIPT.test(receiptId)) return 'settled outcome requires a valid receiptId';
    if (reason !== undefined) return 'settled outcome must not include a reason';
    return null;
  }
  if (status === 'rejected') {
    if (typeof reason !== 'string' || !REASON_CODE.test(reason)) return 'rejected outcome requires an uppercase reason code';
    if (receiptId !== undefined) return 'rejected outcome must not include a receiptId';
    return null;
  }
  return 'status must be settled or rejected';
}

function normalizeOutcomeFields(input: unknown): {
  itemId: string;
  status: SettlementOutcomeStatus;
  receiptId?: string;
  reason?: string;
} {
  if (!isRecord(input)) throw new SettlementBatchError('INVALID_OUTCOME', 'outcome must be an object');
  if (typeof input.itemId !== 'string' || !ID.test(input.itemId)) {
    throw new SettlementBatchError('INVALID_OUTCOME', 'itemId is invalid');
  }
  const receiptId = input.receiptId;
  const reason = input.reason;
  const terminalError = validateTerminalFields(input.status, receiptId, reason);
  if (terminalError !== null) throw new SettlementBatchError('INVALID_OUTCOME', terminalError);
  return {
    itemId: input.itemId,
    status: input.status as SettlementOutcomeStatus,
    ...(receiptId !== undefined ? { receiptId: receiptId as string } : {}),
    ...(reason !== undefined ? { reason: reason as string } : {}),
  };
}

function sameTerminalOutcome(
  existing: SettlementBatchOutcome,
  requested: { status: SettlementOutcomeStatus; receiptId?: string; reason?: string },
): boolean {
  return (
    existing.status === requested.status &&
    existing.receiptId === requested.receiptId &&
    existing.reason === requested.reason
  );
}

/**
 * Append a terminal item outcome to a batch. Outcomes must follow plan order.
 * Replaying an identical outcome for an already recorded item is a no-op
 * (`applied: false`); sending different fields for that item is a conflict.
 */
export async function recordSettlementOutcome(
  plan: SettlementBatchPlan,
  progress: SettlementBatchProgress,
  input: unknown,
  options: SettlementBatchEventOptions = {},
): Promise<RecordSettlementOutcomeResult> {
  const batchId = isRecord(progress) && typeof progress.batchId === 'string' ? progress.batchId : undefined;
  const rawItemId = isRecord(input) && typeof input.itemId === 'string' ? input.itemId : undefined;
  try {
    const verification = await verifySettlementBatchProgress(plan, progress);
    if (!verification.valid) {
      const bindingIssue = verification.reasons.some(
        (reason) =>
          reason === 'invalid_plan' ||
          reason === 'batch_mismatch' ||
          reason === 'digest_mismatch' ||
          reason === 'account_mismatch',
      );
      throw new SettlementBatchError(
        bindingIssue ? 'PLAN_MISMATCH' : 'INVALID_PROGRESS',
        'progress does not match the batch plan or was tampered with',
        { reasons: verification.reasons },
      );
    }
    const requested = normalizeOutcomeFields(input);
    const existing = progress.outcomes.find((outcome) => outcome.itemId === requested.itemId);
    if (existing !== undefined) {
      if (!sameTerminalOutcome(existing, requested)) {
        throw new SettlementBatchError('OUTCOME_CONFLICT', 'a different outcome is already recorded for this item', {
          itemId: requested.itemId,
          existingStatus: existing.status,
          requestedStatus: requested.status,
        });
      }
      options.events?.emit({
        name: 'settlement_batch.outcome_replayed',
        batchId: plan.batchId,
        batchDigest: plan.digest,
        itemId: existing.itemId,
        status: existing.status,
        completed: progress.completed,
        total: progress.total,
      });
      return { progress, outcome: existing, applied: false };
    }

    const expectedItem = plan.items[progress.outcomes.length];
    if (expectedItem === undefined) {
      throw new SettlementBatchError('INVALID_PROGRESS', 'progress is already complete');
    }
    if (requested.itemId !== expectedItem.itemId) {
      throw new SettlementBatchError('OUT_OF_ORDER', 'outcome does not match the next item in the batch', {
        expectedItemId: expectedItem.itemId,
        itemId: requested.itemId,
      });
    }

    const at = isRecord(input) ? input.at : undefined;
    if (typeof at !== 'number' || !Number.isSafeInteger(at) || at < 0) {
      throw new SettlementBatchError('INVALID_OUTCOME', 'at must be a unix timestamp in seconds');
    }
    const previous = progress.outcomes[progress.outcomes.length - 1];
    if (previous !== undefined && at < previous.recordedAt) {
      throw new SettlementBatchError('INVALID_OUTCOME', 'at must not move backwards within a batch', {
        previousAt: previous.recordedAt,
        at,
      });
    }

    const seq = progress.outcomes.length;
    const entryBase = {
      seq,
      itemId: requested.itemId,
      status: requested.status,
      ...(requested.receiptId !== undefined ? { receiptId: requested.receiptId } : {}),
      ...(requested.reason !== undefined ? { reason: requested.reason } : {}),
      recordedAt: at,
      previousDigest: progress.headDigest,
    };
    const digest = await sha256Hex(outcomeDigestPayload(plan.batchId, plan.digest, entryBase));
    const outcome = freezeOutcome({ ...entryBase, digest });
    const outcomes = Object.freeze([...progress.outcomes, outcome]);
    const completed = outcomes.length;
    const status: SettlementBatchStatus = completed === plan.total ? 'completed' : 'open';
    const nextItemId = status === 'completed' ? null : (plan.items[completed]?.itemId ?? null);
    const base = {
      schemaVersion: 1 as const,
      batchId: plan.batchId,
      batchDigest: plan.digest,
      accountId: plan.accountId,
      status,
      outcomes,
      completed,
      total: plan.total,
      nextItemId,
      headDigest: digest,
    };
    const checkpointDigest = await sha256Hex(checkpointDigestPayload(base));
    const nextProgress = freezeProgress({ ...base, checkpointDigest });
    options.events?.emit({
      name: 'settlement_batch.outcome_recorded',
      batchId: plan.batchId,
      batchDigest: plan.digest,
      itemId: outcome.itemId,
      status: outcome.status,
      ...(outcome.reason !== undefined ? { reason: outcome.reason } : {}),
      completed,
      total: plan.total,
    });
    return { progress: nextProgress, outcome, applied: true };
  } catch (error) {
    if (error instanceof SettlementBatchError) {
      options.events?.emit({
        name: 'settlement_batch.outcome_rejected',
        reason: error.code,
        ...(batchId !== undefined ? { batchId } : {}),
        ...(rawItemId !== undefined ? { itemId: rawItemId } : {}),
      });
    }
    throw error;
  }
}

/**
 * Verify a plan/progress pair. Checks bindings, sequence, terminal fields,
 * hash-chain links, next item/status and the checkpoint digest without
 * throwing on malformed input.
 */
export async function verifySettlementBatchProgress(
  plan: SettlementBatchPlan,
  progress: unknown,
): Promise<SettlementBatchProgressVerification> {
  const invalid = (reasons: SettlementBatchProgressIssue[]): SettlementBatchProgressVerification =>
    Object.freeze({
      valid: false,
      reasons: Object.freeze([...new Set(reasons)]),
      completed: 0,
      total: 0,
      nextItemId: null,
    });
  if (!isRecord(plan)) return invalid(['invalid_plan']);
  let batch: NormalizedBatch;
  let planDigest: string;
  try {
    batch = buildNormalizedBatch({ batchId: plan.batchId, accountId: plan.accountId, items: plan.items });
    planDigest = await sha256Hex(planDigestPayload(batch));
  } catch {
    return invalid(['invalid_plan']);
  }
  if (plan.digest !== planDigest || plan.total !== batch.items.length || plan.schemaVersion !== 1) {
    return invalid(['invalid_plan']);
  }
  if (!isRecord(progress)) return invalid(['invalid_progress']);

  const issues: SettlementBatchProgressIssue[] = [];
  if (progress.schemaVersion !== 1) issues.push('invalid_progress');
  if (progress.batchId !== batch.batchId) issues.push('batch_mismatch');
  if (progress.batchDigest !== planDigest) issues.push('digest_mismatch');
  if (progress.accountId !== batch.accountId) issues.push('account_mismatch');
  if (progress.total !== batch.items.length) issues.push('total_mismatch');
  if (!Array.isArray(progress.outcomes)) return invalid([...issues, 'outcome_invalid']);
  const rawOutcomes = progress.outcomes;
  if (rawOutcomes.length > batch.items.length) issues.push('outcome_invalid');

  const outcomes: SettlementBatchOutcome[] = [];
  let previousDigest = SETTLEMENT_BATCH_GENESIS_DIGEST;
  let previousAt = -1;
  for (let index = 0; index < rawOutcomes.length && index < batch.items.length; index += 1) {
    const raw = rawOutcomes[index];
    if (!isRecord(raw)) {
      issues.push('outcome_invalid');
      break;
    }
    if (raw.seq !== index) issues.push('sequence_invalid');
    if (raw.itemId !== batch.items[index].itemId) issues.push('sequence_invalid');
    const terminalError = validateTerminalFields(raw.status, raw.receiptId, raw.reason);
    if (terminalError !== null) issues.push('outcome_invalid');
    if (typeof raw.recordedAt !== 'number' || !Number.isSafeInteger(raw.recordedAt) || raw.recordedAt < 0 || raw.recordedAt < previousAt) {
      issues.push('outcome_invalid');
    }
    if (raw.previousDigest !== previousDigest) issues.push('chain_invalid');
    if (terminalError !== null || typeof raw.recordedAt !== 'number') break;

    const entryBase: Omit<SettlementBatchOutcome, 'digest'> = {
      seq: index,
      itemId: String(raw.itemId),
      status: raw.status as SettlementOutcomeStatus,
      ...(typeof raw.receiptId === 'string' ? { receiptId: raw.receiptId } : {}),
      ...(typeof raw.reason === 'string' ? { reason: raw.reason } : {}),
      recordedAt: raw.recordedAt,
      previousDigest,
    };
    const expectedDigest = await sha256Hex(outcomeDigestPayload(batch.batchId, planDigest, entryBase));
    if (raw.digest !== expectedDigest) issues.push('chain_invalid');
    outcomes.push(freezeOutcome({ ...entryBase, digest: expectedDigest }));
    previousDigest = typeof raw.digest === 'string' ? raw.digest : expectedDigest;
    previousAt = raw.recordedAt;
  }
  if (issues.length > 0) return invalid(issues);

  const completed = outcomes.length;
  const expectedStatus: SettlementBatchStatus = completed === batch.items.length ? 'completed' : 'open';
  const expectedNext = expectedStatus === 'completed' ? null : batch.items[completed].itemId;
  if (progress.completed !== completed) issues.push('status_mismatch');
  if (progress.status !== expectedStatus) issues.push('status_mismatch');
  if (progress.nextItemId !== expectedNext) issues.push('next_item_mismatch');
  const expectedHead = outcomes.length === 0 ? SETTLEMENT_BATCH_GENESIS_DIGEST : outcomes[outcomes.length - 1].digest;
  if (progress.headDigest !== expectedHead) issues.push('chain_invalid');

  const expectedCheckpoint = await sha256Hex(
    checkpointDigestPayload({
      batchId: batch.batchId,
      batchDigest: planDigest,
      accountId: batch.accountId,
      status: expectedStatus,
      outcomes,
      completed,
      total: batch.items.length,
      nextItemId: expectedNext,
      headDigest: expectedHead,
    }),
  );
  if (progress.checkpointDigest !== expectedCheckpoint) issues.push('checkpoint_digest_mismatch');
  if (issues.length > 0) return invalid(issues);

  return Object.freeze({
    valid: true,
    reasons: Object.freeze([]),
    completed,
    total: batch.items.length,
    nextItemId: expectedNext,
  });
}

/** Deterministic idempotency key for one item of a planned batch. */
export async function computeSettlementItemIdempotencyKey(plan: SettlementBatchPlan, itemId: string): Promise<string> {
  if (!ID.test(itemId) || !plan.items.some((item) => item.itemId === itemId)) {
    throw new SettlementBatchError('INVALID_OUTCOME', 'itemId is not part of the batch');
  }
  return sha256Hex(`settlement-item:v1:${plan.digest}:${itemId}`);
}

/**
 * Encode a plan and its verified progress as JSON for local persistence.
 * Refuses to serialize a plan/progress pair that does not verify.
 */
export async function encodeSettlementBatchState(
  plan: SettlementBatchPlan,
  progress: SettlementBatchProgress,
): Promise<string> {
  const verification = await verifySettlementBatchProgress(plan, progress);
  if (!verification.valid) {
    throw new SettlementBatchError('INVALID_PROGRESS', 'cannot persist invalid settlement progress', {
      reasons: verification.reasons,
    });
  }
  return JSON.stringify({
    schemaVersion: SETTLEMENT_BATCH_SCHEMA_VERSION,
    batch: {
      batchId: plan.batchId,
      accountId: plan.accountId,
      items: plan.items.map((item) => ({
        itemId: item.itemId,
        escrowId: item.escrowId,
        recipient: item.recipient,
        amountMinor: item.amountMinor,
        asset: item.asset,
        ...(item.memo !== undefined ? { memo: item.memo } : {}),
      })),
    },
    progress: {
      schemaVersion: 1,
      batchId: progress.batchId,
      batchDigest: progress.batchDigest,
      accountId: progress.accountId,
      status: progress.status,
      outcomes: progress.outcomes.map((outcome) => ({
        seq: outcome.seq,
        itemId: outcome.itemId,
        status: outcome.status,
        ...(outcome.receiptId !== undefined ? { receiptId: outcome.receiptId } : {}),
        ...(outcome.reason !== undefined ? { reason: outcome.reason } : {}),
        recordedAt: outcome.recordedAt,
        previousDigest: outcome.previousDigest,
        digest: outcome.digest,
      })),
      completed: progress.completed,
      total: progress.total,
      nextItemId: progress.nextItemId,
      headDigest: progress.headDigest,
      checkpointDigest: progress.checkpointDigest,
    },
  });
}

/**
 * Decode persisted settlement state and verify that the batch, chain and
 * checkpoint digest are intact. Any tampering, truncation or unknown schema is
 * rejected with `CORRUPT_STATE`.
 */
export async function decodeSettlementBatchState(encoded: unknown): Promise<SettlementBatchState> {
  if (typeof encoded !== 'string' || encoded.length === 0 || encoded.length > MAX_STATE_LENGTH) {
    throw new SettlementBatchError('CORRUPT_STATE', 'settlement state is missing or too large');
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(encoded);
  } catch {
    throw new SettlementBatchError('CORRUPT_STATE', 'settlement state is not valid JSON');
  }
  if (
    !isRecord(parsed) ||
    parsed.schemaVersion !== SETTLEMENT_BATCH_SCHEMA_VERSION ||
    !isRecord(parsed.batch) ||
    !isRecord(parsed.progress)
  ) {
    throw new SettlementBatchError('CORRUPT_STATE', 'settlement state has an unsupported shape');
  }
  let plan: SettlementBatchPlan;
  try {
    plan = await createSettlementBatchPlan(parsed.batch);
  } catch {
    throw new SettlementBatchError('CORRUPT_STATE', 'persisted settlement batch is invalid');
  }
  const verification = await verifySettlementBatchProgress(plan, parsed.progress);
  if (!verification.valid) {
    throw new SettlementBatchError('CORRUPT_STATE', 'persisted settlement progress failed verification', {
      reasons: verification.reasons,
    });
  }
  const raw = parsed.progress as Record<string, unknown>;
  const outcomes = (raw.outcomes as SettlementBatchOutcome[]).map(freezeOutcome);
  const progress = freezeProgress({
    schemaVersion: 1,
    batchId: raw.batchId as string,
    batchDigest: raw.batchDigest as string,
    accountId: raw.accountId as string,
    status: raw.status as SettlementBatchStatus,
    outcomes,
    completed: raw.completed as number,
    total: raw.total as number,
    nextItemId: raw.nextItemId as string | null,
    headDigest: raw.headDigest as string,
    checkpointDigest: raw.checkpointDigest as string,
  });
  return Object.freeze({ plan, progress });
}
