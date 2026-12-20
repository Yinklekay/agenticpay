import { describe, expect, it } from 'vitest';
import {
  MAX_SETTLEMENT_BATCH_ITEMS,
  SETTLEMENT_BATCH_GENESIS_DIGEST,
  SettlementBatchError,
  computeSettlementItemIdempotencyKey,
  createSettlementBatchEvents,
  createSettlementBatchPlan,
  createSettlementBatchProgress,
  decodeSettlementBatchState,
  encodeSettlementBatchState,
  recordSettlementOutcome,
  verifySettlementBatchProgress,
  type SettlementBatchErrorCode,
  type SettlementBatchInput,
  type SettlementBatchPlan,
  type SettlementBatchProgress,
} from './index';

function batch(overrides: Partial<SettlementBatchInput> = {}): SettlementBatchInput {
  return {
    batchId: 'batch_1',
    accountId: 'acct_1',
    items: [
      { itemId: 'it_2', escrowId: 'esc_2', recipient: 'GBRPYHIL2CI3FNQ4BXLFMNDLFJUNPU2HY3ZMFSHONUCEOASW7QC7OX2H', amountMinor: '2000', asset: 'usdc' },
      { itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC123', amountMinor: '1000', asset: 'USDC', memo: 'Invoice 1' },
      { itemId: 'it_3', escrowId: 'esc_3', recipient: '0xabc123', amountMinor: '3000', asset: 'XLM' },
    ],
    ...overrides,
  };
}

async function expectError(promise: Promise<unknown>, code: SettlementBatchErrorCode): Promise<SettlementBatchError> {
  const error = await promise.then(
    () => null,
    (err: unknown) => err,
  );
  expect(error).toBeInstanceOf(SettlementBatchError);
  expect((error as SettlementBatchError).code).toBe(code);
  return error as SettlementBatchError;
}

async function planned(input: SettlementBatchInput = batch()) {
  const lines: string[] = [];
  const events = createSettlementBatchEvents((line) => lines.push(line));
  const plan = await createSettlementBatchPlan(input, { events });
  const progress = await createSettlementBatchProgress(plan);
  return { plan, progress, events, lines };
}

describe('settlement batch contract', () => {
  it('validates, normalizes and deterministically plans a batch', async () => {
    const first = await planned();
    expect(first.plan.total).toBe(3);
    expect(first.plan.items.map((item) => item.itemId)).toEqual(['it_1', 'it_2', 'it_3']);
    expect(first.plan.items[1].asset).toBe('USDC');
    expect(first.plan.digest).toMatch(/^[0-9a-f]{64}$/);
    expect(first.plan.schemaVersion).toBe(1);
    expect(Object.isFrozen(first.plan)).toBe(true);
    expect(Object.isFrozen(first.plan.items)).toBe(true);
    expect(Object.isFrozen(first.plan.items[0])).toBe(true);

    const reordered = await createSettlementBatchPlan(batch({ items: [...(batch().items as unknown[])].reverse() }));
    expect(reordered.digest).toBe(first.plan.digest);
    const changedMemo = await createSettlementBatchPlan(batch({
      items: (batch().items as Array<Record<string, unknown>>).map((item) => (item.itemId === 'it_1' ? { ...item, memo: 'Invoice 2' } : item)),
    }));
    expect(changedMemo.digest).not.toBe(first.plan.digest);
    const changedOrder = await createSettlementBatchPlan(batch({
      items: (batch().items as Array<Record<string, unknown>>).map((item) => (item.itemId === 'it_2' ? { ...item, memo: 'memo' } : item)),
    }));
    expect(changedOrder.digest).not.toBe(first.plan.digest);

    expect(first.progress).toMatchObject({
      schemaVersion: 1,
      batchId: 'batch_1',
      batchDigest: first.plan.digest,
      accountId: 'acct_1',
      status: 'open',
      outcomes: [],
      completed: 0,
      total: 3,
      nextItemId: 'it_1',
      headDigest: SETTLEMENT_BATCH_GENESIS_DIGEST,
    });
    expect(first.progress.checkpointDigest).toMatch(/^[0-9a-f]{64}$/);
    expect(Object.isFrozen(first.progress)).toBe(true);
    expect(first.events.snapshot()).toEqual({
      'settlement_batch.planned': 1,
    });
    expect(JSON.parse(first.lines[0])).toMatchObject({
      service: 'settlement-batch',
      event: 'settlement_batch.planned',
      batchId: 'batch_1',
      batchDigest: first.plan.digest,
      total: 3,
    });
    expect(first.lines.join('\n')).not.toContain('GABC123');

    const badInputs: unknown[] = [
      null,
      [],
      {},
      batch({ batchId: 'bad id' }),
      batch({ accountId: '' }),
      batch({ items: [] }),
      batch({ items: new Array(MAX_SETTLEMENT_BATCH_ITEMS + 1).fill(batch().items as unknown[]).flat().map((item, index) => ({ ...(item as object), itemId: `it_${index}`, escrowId: `esc_${index}` })) }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC', amountMinor: '0', asset: 'USDC' }] }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC', amountMinor: '-5', asset: 'USDC' }] }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC', amountMinor: '1.5', asset: 'USDC' }] }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC', amountMinor: '10', asset: 'US-DC' }] }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'bad recipient', amountMinor: '10', asset: 'USDC' }] }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC', amountMinor: '10', asset: 'USDC', memo: ' ' }] }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC', amountMinor: '10', asset: 'USDC', memo: 'x'.repeat(141) }] }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC', amountMinor: '10', asset: 'USDC' }, { itemId: 'it_1', escrowId: 'esc_2', recipient: 'GDEF', amountMinor: '10', asset: 'USDC' }] }),
      batch({ items: [{ itemId: 'it_1', escrowId: 'esc_1', recipient: 'GABC', amountMinor: '10', asset: 'USDC' }, { itemId: 'it_2', escrowId: 'esc_1', recipient: 'GDEF', amountMinor: '10', asset: 'USDC' }] }),
      batch({ items: ['not-an-object'] }),
    ];
    for (const invalid of badInputs) {
      const invalidPlan = await expectError(createSettlementBatchPlan(invalid), 'INVALID_BATCH');
      expect(invalidPlan.message.length).toBeGreaterThan(0);
    }
    const invalidEvents = createSettlementBatchEvents(() => {});
    await expectError(createSettlementBatchPlan({}, { events: invalidEvents }), 'INVALID_BATCH');
    expect(invalidEvents.snapshot()).toEqual({ 'settlement_batch.batch_rejected.invalid_batch': 1 });
  });

  it('inserts the maximum number of items and rejects a corrupted plan digest', async () => {
    const items = Array.from({ length: MAX_SETTLEMENT_BATCH_ITEMS }, (_, index) => ({
      itemId: `it_${String(index).padStart(4, '0')}`,
      escrowId: `esc_${index}`,
      recipient: 'GABC',
      amountMinor: String(index + 1),
      asset: 'USDC',
    }));
    const plan = await createSettlementBatchPlan(batch({ items }));
    expect(plan.total).toBe(MAX_SETTLEMENT_BATCH_ITEMS);
    expect(plan.items[0].itemId).toBe('it_0000');

    const { plan: basePlan, progress } = await planned();
    const badPlan = { ...basePlan, digest: 'f'.repeat(64) } as SettlementBatchPlan;
    await expectError(createSettlementBatchProgress(badPlan), 'INVALID_PROGRESS');
    await expectError(recordSettlementOutcome(badPlan, progress, {
      itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', at: 100,
    }), 'PLAN_MISMATCH');
  });

  it('records ordered terminal outcomes idempotently and completes the batch', async () => {
    const { plan, progress: initial, events, lines } = await planned();
    const first = await recordSettlementOutcome(plan, initial, {
      itemId: 'it_1',
      status: 'settled',
      receiptId: 'rcpt_1',
      at: 100,
    }, { events });
    expect(first.applied).toBe(true);
    expect(first.outcome).toMatchObject({
      seq: 0,
      itemId: 'it_1',
      status: 'settled',
      receiptId: 'rcpt_1',
      recordedAt: 100,
      previousDigest: SETTLEMENT_BATCH_GENESIS_DIGEST,
    });
    expect(first.outcome.digest).toMatch(/^[0-9a-f]{64}$/);
    expect(first.outcome.reason).toBeUndefined();
    expect(first.progress).toMatchObject({
      status: 'open',
      completed: 1,
      nextItemId: 'it_2',
      headDigest: first.outcome.digest,
    });
    expect(first.progress.checkpointDigest).not.toBe(initial.checkpointDigest);
    expect(Object.isFrozen(first.outcome)).toBe(true);
    expect(Object.isFrozen(first.progress.outcomes)).toBe(true);

    const replay = await recordSettlementOutcome(plan, first.progress, {
      itemId: 'it_1',
      status: 'settled',
      receiptId: 'rcpt_1',
      at: 999,
    }, { events });
    expect(replay.applied).toBe(false);
    expect(replay.progress).toBe(first.progress);
    expect(replay.outcome).toBe(first.outcome);

    const conflict = await expectError(
      recordSettlementOutcome(plan, first.progress, { itemId: 'it_1', status: 'settled', receiptId: 'rcpt_other', at: 101 }, { events }),
      'OUTCOME_CONFLICT',
    );
    expect(conflict.details).toMatchObject({ itemId: 'it_1', existingStatus: 'settled', requestedStatus: 'settled' });
    await expectError(
      recordSettlementOutcome(plan, first.progress, { itemId: 'it_1', status: 'rejected', reason: 'NOPE', at: 101 }, { events }),
      'OUTCOME_CONFLICT',
    );

    const outOfOrder = await expectError(
      recordSettlementOutcome(plan, first.progress, { itemId: 'it_3', status: 'settled', receiptId: 'rcpt_3', at: 101 }, { events }),
      'OUT_OF_ORDER',
    );
    expect(outOfOrder.details).toMatchObject({ expectedItemId: 'it_2', itemId: 'it_3' });

    const second = await recordSettlementOutcome(plan, first.progress, {
      itemId: 'it_2',
      status: 'rejected',
      reason: 'INSUFFICIENT_FUNDS',
      at: 100,
    }, { events });
    expect(second.outcome).toMatchObject({
      seq: 1,
      itemId: 'it_2',
      status: 'rejected',
      reason: 'INSUFFICIENT_FUNDS',
      recordedAt: 100,
      previousDigest: first.outcome.digest,
    });
    expect(second.outcome.receiptId).toBeUndefined();

    const third = await recordSettlementOutcome(plan, second.progress, {
      itemId: 'it_3',
      status: 'settled',
      receiptId: 'rcpt_3',
      at: 105,
    }, { events });
    expect(third.progress).toMatchObject({
      status: 'completed',
      completed: 3,
      total: 3,
      nextItemId: null,
      headDigest: third.outcome.digest,
    });
    expect(third.outcome.seq).toBe(2);
    expect(third.outcome.previousDigest).toBe(second.outcome.digest);

    const afterComplete = await recordSettlementOutcome(plan, third.progress, {
      itemId: 'it_3',
      status: 'settled',
      receiptId: 'rcpt_3',
      at: 200,
    }, { events });
    expect(afterComplete.applied).toBe(false);
    await expectError(
      recordSettlementOutcome(plan, third.progress, { itemId: 'it_9', status: 'settled', receiptId: 'rcpt_9', at: 200 }, { events }),
      'INVALID_PROGRESS',
    );

    expect(events.snapshot()).toMatchObject({
      'settlement_batch.planned': 1,
      'settlement_batch.outcome_recorded.settled': 2,
      'settlement_batch.outcome_recorded.rejected': 1,
      'settlement_batch.outcome_replayed.settled': 2,
      'settlement_batch.outcome_rejected.outcome_conflict': 2,
      'settlement_batch.outcome_rejected.out_of_order': 1,
      'settlement_batch.outcome_rejected.invalid_progress': 1,
    });
    expect(lines.some((line) => line.includes('INSUFFICIENT_FUNDS'))).toBe(true);
    expect(lines.every((line) => !line.includes('GABC123'))).toBe(true);
  });

  it('rejects malformed, conflicting and backwards outcomes with typed errors', async () => {
    const { plan, progress } = await planned();
    const invalidOutcomes: unknown[] = [
      null,
      'settled',
      { itemId: 'bad item', status: 'settled', receiptId: 'rcpt_1', at: 100 },
      { itemId: 'it_1', status: 'settled', at: 100 },
      { itemId: 'it_1', status: 'settled', receiptId: 'bad receipt', at: 100 },
      { itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', reason: 'NOPE', at: 100 },
      { itemId: 'it_1', status: 'rejected', at: 100 },
      { itemId: 'it_1', status: 'rejected', reason: 'lowercase', at: 100 },
      { itemId: 'it_1', status: 'rejected', reason: 'TOO_SHORT', receiptId: 'rcpt_1', at: 100 },
      { itemId: 'it_1', status: 'pending', receiptId: 'rcpt_1', at: 100 },
      { itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1' },
      { itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', at: -1 },
      { itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', at: 1.5 },
    ];
    for (const invalid of invalidOutcomes) {
      await expectError(recordSettlementOutcome(plan, progress, invalid), 'INVALID_OUTCOME');
    }
    const first = await recordSettlementOutcome(plan, progress, {
      itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', at: 100,
    });
    await expectError(
      recordSettlementOutcome(plan, first.progress, { itemId: 'it_2', status: 'settled', receiptId: 'rcpt_2', at: 99 }),
      'INVALID_OUTCOME',
    );
    const unknownItem = await expectError(
      recordSettlementOutcome(plan, first.progress, { itemId: 'it_9', status: 'settled', receiptId: 'rcpt_2', at: 101 }),
      'OUT_OF_ORDER',
    );
    expect(unknownItem.details).toMatchObject({ expectedItemId: 'it_2', itemId: 'it_9' });
  });

  it('verifies plans, chains and checkpoints and reports tampering', async () => {
    const { plan, progress: initial } = await planned();
    expect(await verifySettlementBatchProgress(plan, initial)).toEqual({
      valid: true,
      reasons: [],
      completed: 0,
      total: 3,
      nextItemId: 'it_1',
    });
    const first = await recordSettlementOutcome(plan, initial, {
      itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', at: 100,
    });
    const second = await recordSettlementOutcome(plan, first.progress, {
      itemId: 'it_2', status: 'rejected', reason: 'INSUFFICIENT_FUNDS', at: 101,
    });
    expect(await verifySettlementBatchProgress(plan, second.progress)).toMatchObject({
      valid: true,
      reasons: [],
      completed: 2,
      total: 3,
      nextItemId: 'it_3',
    });

    const tamperOutcome = (mutate: (progress: SettlementBatchProgress) => SettlementBatchProgress) =>
      verifySettlementBatchProgress(plan, mutate(second.progress));

    expect((await tamperOutcome((p) => ({
      ...p,
      outcomes: [{ ...p.outcomes[0], receiptId: 'rcpt_tampered' }, p.outcomes[1]],
    }))).reasons).toContain('chain_invalid');
    expect((await tamperOutcome((p) => ({
      ...p,
      outcomes: [{ ...p.outcomes[0], digest: 'f'.repeat(64) }, p.outcomes[1]],
    }))).reasons).toContain('chain_invalid');
    expect((await tamperOutcome((p) => ({
      ...p,
      outcomes: [p.outcomes[1], p.outcomes[0]],
    }))).reasons).toEqual(expect.arrayContaining(['sequence_invalid', 'chain_invalid']));
    expect((await tamperOutcome((p) => ({
      ...p,
      outcomes: [p.outcomes[0]],
    }))).reasons).toEqual(expect.arrayContaining(['status_mismatch', 'next_item_mismatch', 'checkpoint_digest_mismatch']));
    expect((await tamperOutcome((p) => ({
      ...p,
      outcomes: [{ ...p.outcomes[0], seq: 4 }, p.outcomes[1]],
    }))).reasons).toEqual(['sequence_invalid']);
    expect((await tamperOutcome((p) => ({ ...p, checkpointDigest: 'a'.repeat(64) }))).reasons).toEqual(['checkpoint_digest_mismatch']);
    expect((await tamperOutcome((p) => ({ ...p, nextItemId: 'it_2' }))).reasons).toContain('next_item_mismatch');
    expect((await tamperOutcome((p) => ({ ...p, status: 'completed' }))).reasons).toContain('status_mismatch');
    expect((await tamperOutcome((p) => ({ ...p, batchDigest: 'a'.repeat(64) }))).reasons).toContain('digest_mismatch');
    expect((await tamperOutcome((p) => ({ ...p, batchId: 'other' }))).reasons).toContain('batch_mismatch');
    expect((await tamperOutcome((p) => ({ ...p, accountId: 'other' }))).reasons).toContain('account_mismatch');
    expect((await tamperOutcome((p) => ({ ...p, total: 9 }))).reasons).toContain('total_mismatch');
    expect((await tamperOutcome((p) => ({ ...p, schemaVersion: 2 as 1 }))).reasons).toContain('invalid_progress');
    expect((await tamperOutcome((p) => ({ ...p, outcomes: 'none' as unknown as SettlementBatchProgress['outcomes'] }))).reasons).toContain('outcome_invalid');
    expect((await tamperOutcome((p) => ({
      ...p,
      outcomes: [{ ...p.outcomes[0], status: 'rejected' as const, reason: undefined }, p.outcomes[1]],
    }))).reasons).toContain('outcome_invalid');
    expect((await tamperOutcome((p) => ({
      ...p,
      outcomes: [{ ...p.outcomes[0], recordedAt: -5 }, p.outcomes[1]],
    }))).reasons).toContain('outcome_invalid');
    expect((await tamperOutcome((p) => ({
      ...p,
      outcomes: [{ ...p.outcomes[0] }, { ...p.outcomes[1], recordedAt: 50 }],
    }))).reasons).toContain('outcome_invalid');

    expect(await verifySettlementBatchProgress(null as unknown as SettlementBatchPlan, initial)).toMatchObject({
      valid: false,
      reasons: ['invalid_plan'],
    });
    expect(await verifySettlementBatchProgress(plan, null)).toMatchObject({
      valid: false,
      reasons: ['invalid_progress'],
    });
    expect(await verifySettlementBatchProgress({ ...plan, digest: 'bad' }, initial)).toMatchObject({
      valid: false,
      reasons: ['invalid_plan'],
    });

    await expectError(
      recordSettlementOutcome(plan, { ...second.progress, checkpointDigest: 'a'.repeat(64) }, {
        itemId: 'it_3', status: 'settled', receiptId: 'rcpt_3', at: 102,
      }),
      'INVALID_PROGRESS',
    );
    const otherPlan = await createSettlementBatchPlan(batch({ batchId: 'batch_2' }));
    const mismatch = await expectError(
      recordSettlementOutcome(otherPlan, second.progress, { itemId: 'it_3', status: 'settled', receiptId: 'rcpt_3', at: 102 }),
      'PLAN_MISMATCH',
    );
    expect(mismatch.details?.reasons).toEqual(expect.arrayContaining(['batch_mismatch', 'digest_mismatch']));

    const wrongProgress = await createSettlementBatchProgress(plan);
    const tamperedInitial = { ...wrongProgress, nextItemId: 'it_2', checkpointDigest: 'b'.repeat(64) };
    await expectError(
      recordSettlementOutcome(plan, tamperedInitial, { itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', at: 100 }),
      'INVALID_PROGRESS',
    );
  });

  it('encodes and decodes verified state and rejects corrupt or tampered payloads', async () => {
    const { plan, progress: initial } = await planned();
    const first = await recordSettlementOutcome(plan, initial, {
      itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', at: 100,
    });
    const encoded = await encodeSettlementBatchState(plan, first.progress);
    const decoded = await decodeSettlementBatchState(encoded);
    expect(decoded.plan.digest).toBe(plan.digest);
    expect(decoded.plan.items).toEqual(plan.items);
    expect(decoded.progress).toEqual(first.progress);
    expect(Object.isFrozen(decoded.plan)).toBe(true);
    expect(Object.isFrozen(decoded.progress.outcomes)).toBe(true);
    expect(Object.isFrozen(decoded.progress.outcomes[0])).toBe(true);
    expect(await verifySettlementBatchProgress(decoded.plan, decoded.progress)).toMatchObject({ valid: true });
    const continued = await recordSettlementOutcome(decoded.plan, decoded.progress, {
      itemId: 'it_2', status: 'rejected', reason: 'ESCROW_EXPIRED', at: 101,
    });
    expect(continued.progress.completed).toBe(2);

    await expectError(
      encodeSettlementBatchState(plan, { ...first.progress, checkpointDigest: 'a'.repeat(64) }),
      'INVALID_PROGRESS',
    );

    for (const bad of ['', 'not json', '[]', JSON.stringify({ schemaVersion: 2 }), 'x'.repeat(1_000_001), null, 42]) {
      await expectError(decodeSettlementBatchState(bad), 'CORRUPT_STATE');
    }
    const parsed = JSON.parse(encoded) as Record<string, unknown>;
    const tamper = (mutate: (state: Record<string, any>) => void) => {
      const copy = JSON.parse(JSON.stringify(parsed));
      mutate(copy);
      return decodeSettlementBatchState(JSON.stringify(copy));
    };
    await expectError(tamper((state) => { state.batch.items[0].amountMinor = '999999'; }), 'CORRUPT_STATE');
    await expectError(tamper((state) => { delete state.batch.items[0]; }), 'CORRUPT_STATE');
    await expectError(tamper((state) => { state.batch.batchId = 'bad id'; }), 'CORRUPT_STATE');
    await expectError(tamper((state) => { state.progress.outcomes[0].receiptId = 'rcpt_bad'; }), 'CORRUPT_STATE');
    await expectError(tamper((state) => { state.progress.checkpointDigest = 'a'.repeat(64); }), 'CORRUPT_STATE');
    await expectError(tamper((state) => { state.progress.schemaVersion = 2; }), 'CORRUPT_STATE');
    await expectError(tamper((state) => { state.progress.outcomes = 'none'; }), 'CORRUPT_STATE');
  });

  it('derives deterministic per-item idempotency keys and swallows event sink failures', async () => {
    const { plan } = await planned();
    const key1 = await computeSettlementItemIdempotencyKey(plan, 'it_1');
    expect(key1).toMatch(/^[0-9a-f]{64}$/);
    expect(await computeSettlementItemIdempotencyKey(plan, 'it_1')).toBe(key1);
    expect(await computeSettlementItemIdempotencyKey(plan, 'it_2')).not.toBe(key1);
    const otherPlan = await createSettlementBatchPlan(batch({ batchId: 'batch_2' }));
    expect(await computeSettlementItemIdempotencyKey(otherPlan, 'it_1')).not.toBe(key1);
    await expectError(computeSettlementItemIdempotencyKey(plan, 'it_9'), 'INVALID_OUTCOME');
    await expectError(computeSettlementItemIdempotencyKey(plan, 'bad id'), 'INVALID_OUTCOME');

    const events = createSettlementBatchEvents(() => {
      throw new Error('sink down');
    });
    const failingPlan = await createSettlementBatchPlan(batch(), { events });
    const failingProgress = await createSettlementBatchProgress(failingPlan);
    const recorded = await recordSettlementOutcome(failingPlan, failingProgress, {
      itemId: 'it_1', status: 'settled', receiptId: 'rcpt_1', at: 100,
    }, { events });
    expect(recorded.applied).toBe(true);
    expect(events.snapshot()['settlement_batch.planned']).toBe(1);
    expect(events.snapshot()['settlement_batch.outcome_recorded.settled']).toBe(1);
  });
});
