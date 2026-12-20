import { describe, expect, it } from 'vitest';
import {
  SettlementBatchError,
  computeSettlementItemIdempotencyKey,
  createSettlementBatchEvents,
  createSettlementBatchPlan,
  type SettlementBatchInput,
  type SettlementBatchItem,
} from '../../../contracts/escrow/settlement_batch/index';
import {
  SettlementBatchRunError,
  SettlementBatchRunner,
  createMemorySettlementBatchStorage,
  settlementBatchStorageKey,
  type SettlementBatchRunErrorCode,
  type SettlementBatchStorage,
  type SettlementBatchTransport,
  type SettlementBatchTransportRequest,
  type SettlementBatchTransportResponse,
} from './settlement_batch';

const ACCOUNT = 'acct_1';
const RECIPIENT = 'GBRPYHIL2CI3FNQ4BXLFMNDLFJUNPU2HY3ZMFSHONUCEOASW7QC7OX2H';

function batch(overrides: Partial<SettlementBatchInput> = {}): SettlementBatchInput {
  return {
    batchId: 'batch_1',
    accountId: ACCOUNT,
    items: [
      { itemId: 'it_2', escrowId: 'esc_2', recipient: 'GABC123', amountMinor: '2000', asset: 'USDC' },
      { itemId: 'it_1', escrowId: 'esc_1', recipient: RECIPIENT, amountMinor: '1000', asset: 'USDC', memo: 'Private memo 1' },
      { itemId: 'it_3', escrowId: 'esc_3', recipient: 'GDEF456', amountMinor: '3000', asset: 'XLM' },
    ],
    ...overrides,
  };
}

function mapStorage(initial: Record<string, string> = {}) {
  const values = new Map(Object.entries(initial));
  const storage: SettlementBatchStorage = {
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
  return { storage, values };
}

async function expectRunError(promise: Promise<unknown>, code: SettlementBatchRunErrorCode): Promise<SettlementBatchRunError> {
  const error = await promise.then(
    () => null,
    (err: unknown) => err,
  );
  expect(error).toBeInstanceOf(SettlementBatchRunError);
  expect((error as SettlementBatchRunError).code).toBe(code);
  return error as SettlementBatchRunError;
}

function recordingTransport(
  respond: (request: SettlementBatchTransportRequest, index: number) => Promise<SettlementBatchTransportResponse> | SettlementBatchTransportResponse,
) {
  const requests: SettlementBatchTransportRequest[] = [];
  const transport: SettlementBatchTransport = {
    async settleItem(request) {
      requests.push(request);
      return respond(request, requests.length - 1);
    },
  };
  return { transport, requests };
}

function defaultResponse(request: SettlementBatchTransportRequest): SettlementBatchTransportResponse {
  if (request.item.itemId === 'it_2') return { status: 'rejected', reason: 'ESCROW_NOT_FUNDED' };
  return { status: 'settled', receiptId: `rcpt_${request.item.itemId}` };
}

describe('mobile settlement batch runner', () => {
  it('settles items in plan order, persists progress and exposes verified status', async () => {
    const { storage, values } = mapStorage();
    const lines: string[] = [];
    const events = createSettlementBatchEvents((line) => lines.push(line));
    const { transport, requests } = recordingTransport(defaultResponse);
    let now = 200;
    const runner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport,
      storage,
      events,
      nowSeconds: () => now++,
    });

    const result = await runner.start(batch());
    const plan = await createSettlementBatchPlan(batch());
    expect(result).toMatchObject({
      batchId: 'batch_1',
      batchDigest: plan.digest,
      status: 'completed',
      processed: 3,
      settled: 2,
      rejected: 1,
    });
    expect(result.progress).toMatchObject({ status: 'completed', completed: 3, total: 3, nextItemId: null });
    expect(result.progress.outcomes.map((outcome) => [outcome.itemId, outcome.status])).toEqual([
      ['it_1', 'settled'],
      ['it_2', 'rejected'],
      ['it_3', 'settled'],
    ]);
    expect(result.progress.outcomes.map((outcome) => outcome.recordedAt)).toEqual([200, 201, 202]);
    expect(requests.map((request) => request.seq)).toEqual([0, 1, 2]);
    expect(requests.map((request) => request.item.itemId)).toEqual(['it_1', 'it_2', 'it_3']);
    expect(requests[0]).toMatchObject({ batchId: 'batch_1', batchDigest: plan.digest });
    expect(requests[0].idempotencyKey).toBe(await computeSettlementItemIdempotencyKey(plan, 'it_1'));
    expect(requests[1].idempotencyKey).toBe(await computeSettlementItemIdempotencyKey(plan, 'it_2'));
    expect(Object.isFrozen(requests[0].item)).toBe(true);

    const storageKey = settlementBatchStorageKey(ACCOUNT, 'batch_1');
    expect(values.has(storageKey)).toBe(true);
    const storedProgress = await runner.getProgress('batch_1');
    expect(storedProgress).toEqual(result.progress);
    expect(await runner.getProgress('missing_batch')).toBeNull();

    expect(events.snapshot()).toMatchObject({
      'settlement_batch.planned': 1,
      'settlement_batch.started': 1,
      'settlement_batch.outcome_recorded.settled': 2,
      'settlement_batch.outcome_recorded.rejected': 1,
      'settlement_batch.completed': 1,
    });
    expect(events.snapshot()['settlement_batch.paused']).toBeUndefined();
    const parsedLines = lines.map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(parsedLines.every((line) => line.service === 'settlement-batch')).toBe(true);
    expect(parsedLines.some((line) => line.event === 'settlement_batch.completed')).toBe(true);
    expect(lines.join('\n')).not.toContain(RECIPIENT);
    expect(lines.join('\n')).not.toContain('Private memo 1');
    expect(lines.join('\n')).not.toContain('1000');

    await runner.clear('batch_1');
    expect(await runner.getProgress('batch_1')).toBeNull();
    expect(values.size).toBe(0);
  });

  it('resumes from the saved checkpoint after a transport failure without re-settling earlier items', async () => {
    const { storage } = mapStorage();
    const lines: string[] = [];
    const events = createSettlementBatchEvents((line) => lines.push(line));
    let failItem2 = true;
    const first = recordingTransport((request) => {
      if (request.item.itemId === 'it_2' && failItem2) throw new Error('offline');
      return defaultResponse(request);
    });
    const firstRunner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport: first.transport,
      storage,
      events,
      nowSeconds: () => 300,
    });

    const failed = await expectRunError(firstRunner.start(batch()), 'TRANSPORT_FAILED');
    expect(failed.details).toMatchObject({ batchId: 'batch_1', itemId: 'it_2', seq: 1 });
    expect(first.requests.map((request) => request.item.itemId)).toEqual(['it_1', 'it_2']);
    const failedAttempt = first.requests[1];
    const partial = await firstRunner.getProgress('batch_1');
    expect(partial).toMatchObject({ status: 'open', completed: 1, nextItemId: 'it_2' });
    expect(partial?.outcomes.map((outcome) => outcome.itemId)).toEqual(['it_1']);
    expect(events.snapshot()['settlement_batch.paused.transport_failed']).toBe(1);

    failItem2 = false;
    const second = recordingTransport(defaultResponse);
    const secondRunner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport: second.transport,
      storage,
      events,
      nowSeconds: () => 400,
    });
    const resumed = await secondRunner.resume('batch_1');
    expect(resumed).toMatchObject({ status: 'completed', processed: 2, settled: 2, rejected: 1 });
    expect(resumed.progress.outcomes.map((outcome) => outcome.itemId)).toEqual(['it_1', 'it_2', 'it_3']);
    expect(resumed.progress.outcomes.map((outcome) => outcome.recordedAt)).toEqual([300, 400, 400]);
    expect(second.requests.map((request) => request.item.itemId)).toEqual(['it_2', 'it_3']);
    expect(second.requests[0].seq).toBe(1);
    expect(second.requests[0].idempotencyKey).toBe(failedAttempt.idempotencyKey);
    expect(events.snapshot()).toMatchObject({
      'settlement_batch.paused.transport_failed': 1,
      'settlement_batch.resumed': 1,
      'settlement_batch.completed': 1,
    });
    expect(lines.join('\n')).not.toContain(RECIPIENT);
  });

  it('chunks long batches, resumes via start, rejects conflicting plans and keeps completed progress idempotent', async () => {
    const { storage } = mapStorage();
    const events = createSettlementBatchEvents(() => {});
    const { transport, requests } = recordingTransport(defaultResponse);
    const runner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport,
      storage,
      events,
      nowSeconds: () => 500,
      maxItemsPerRun: 1,
    });

    const first = await runner.start(batch());
    expect(first).toMatchObject({ status: 'paused', processed: 1, settled: 1, rejected: 0 });
    expect(first.progress).toMatchObject({ status: 'open', completed: 1, nextItemId: 'it_2' });
    const second = await runner.start(batch());
    expect(second).toMatchObject({ status: 'paused', processed: 1, settled: 1, rejected: 1 });
    expect(second.progress).toMatchObject({ status: 'open', completed: 2, nextItemId: 'it_3' });
    const third = await runner.resume('batch_1');
    expect(third).toMatchObject({ status: 'completed', processed: 1, settled: 2, rejected: 1 });
    expect(requests.map((request) => request.seq)).toEqual([0, 1, 2]);

    const conflict = await expectRunError(
      runner.start(batch({
        items: (batch().items as Array<Record<string, unknown>>).map((item) =>
          item.itemId === 'it_1' ? { ...item, amountMinor: '9999' } : item,
        ),
      })),
      'RESUME_CONFLICT',
    );
    expect(conflict.details).toMatchObject({ batchId: 'batch_1', storedDigest: third.batchDigest });
    expect(await runner.getProgress('batch_1')).toEqual(third.progress);

    const alreadyDone = await runner.resume('batch_1');
    expect(alreadyDone).toMatchObject({ status: 'completed', processed: 0, settled: 2, rejected: 1 });
    expect(requests).toHaveLength(3);
    expect(events.snapshot()).toMatchObject({
      'settlement_batch.started': 1,
      'settlement_batch.resumed': 3,
      'settlement_batch.paused.chunk_limit': 2,
      'settlement_batch.completed': 2,
    });

    const otherAccount = new SettlementBatchRunner({
      accountId: 'acct_2',
      transport,
      storage,
    });
    await expectRunError(otherAccount.start(batch()), 'ACCOUNT_MISMATCH');
    await expectRunError(otherAccount.resume('batch_1'), 'PROGRESS_NOT_FOUND');

    // Simulate a storage entry copied under another account's key: account binding still refuses it.
    const keyForOther = settlementBatchStorageKey('acct_2', 'batch_1');
    const saved = await storage.load(settlementBatchStorageKey(ACCOUNT, 'batch_1'));
    await storage.save(keyForOther, saved!);
    await expectRunError(otherAccount.resume('batch_1'), 'ACCOUNT_MISMATCH');
    await expectRunError(otherAccount.resume('bad id'), 'INVALID_BATCH_ID');
    await expectRunError(otherAccount.getProgress('bad id'), 'INVALID_BATCH_ID');
    await expectRunError(otherAccount.clear('bad id'), 'INVALID_BATCH_ID');
  });

  it('classifies invalid transport responses and retries the same item idempotently', async () => {
    const { storage } = mapStorage();
    const events = createSettlementBatchEvents(() => {});
    let mode: 'unknown' | 'missing_receipt' | 'lowercase_reason' | 'ok' = 'unknown';
    const first = recordingTransport((request): SettlementBatchTransportResponse => {
      if (mode === 'unknown') return { status: 'pending' } as unknown as SettlementBatchTransportResponse;
      if (mode === 'missing_receipt') return { status: 'settled' } as unknown as SettlementBatchTransportResponse;
      if (mode === 'lowercase_reason') return { status: 'rejected', reason: 'not_found' };
      return defaultResponse(request);
    });
    const runner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport: first.transport,
      storage,
      events,
      nowSeconds: () => 600,
    });

    const unknown = await expectRunError(runner.start(batch()), 'INVALID_TRANSPORT_RESPONSE');
    expect(unknown.details).toMatchObject({ batchId: 'batch_1', itemId: 'it_1', seq: 0 });
    expect(await runner.getProgress('batch_1')).toMatchObject({ status: 'open', completed: 0 });
    expect(events.snapshot()['settlement_batch.paused.invalid_transport_response']).toBe(1);

    mode = 'missing_receipt';
    await expectRunError(runner.start(batch()), 'INVALID_TRANSPORT_RESPONSE');
    expect(await runner.getProgress('batch_1')).toMatchObject({ completed: 0 });

    mode = 'lowercase_reason';
    await expectRunError(runner.resume('batch_1'), 'INVALID_TRANSPORT_RESPONSE');
    expect(await runner.getProgress('batch_1')).toMatchObject({ completed: 0 });

    mode = 'ok';
    const completed = await runner.resume('batch_1');
    expect(completed).toMatchObject({ status: 'completed', processed: 3 });
    const item1Attempts = first.requests.filter((request) => request.item.itemId === 'it_1');
    expect(item1Attempts).toHaveLength(4);
    expect(new Set(item1Attempts.map((request) => request.idempotencyKey)).size).toBe(1);
    expect(events.snapshot()['settlement_batch.paused.invalid_transport_response']).toBe(3);
  });

  it('leaves progress untouched on persistence failures and reports storage errors', async () => {
    const transportCalls: SettlementBatchTransportRequest[] = [];
    const untouchedTransport: SettlementBatchTransport = {
      async settleItem(request) {
        transportCalls.push(request);
        return defaultResponse(request);
      },
    };
    const brokenInitialStorage: SettlementBatchStorage = {
      async load() {
        return null;
      },
      async save() {
        throw new Error('disk full');
      },
      async remove() {
        throw new Error('disk full');
      },
    };
    const runner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport: untouchedTransport,
      storage: brokenInitialStorage,
    });
    await expectRunError(runner.start(batch()), 'PERSISTENCE_FAILED');
    expect(transportCalls).toHaveLength(0);
    await expectRunError(runner.clear('batch_1'), 'PERSISTENCE_FAILED');

    const { storage, values } = mapStorage();
    let failSecondSave = true;
    let saveCount = 0;
    const flakyStorage: SettlementBatchStorage = {
      load: (key) => storage.load(key),
      save: async (key, value) => {
        saveCount += 1;
        if (saveCount === 2 && failSecondSave) {
          failSecondSave = false;
          throw new Error('transient write failure');
        }
        await storage.save(key, value);
      },
      remove: (key) => storage.remove(key),
    };
    const first = recordingTransport(defaultResponse);
    const flakyRunner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport: first.transport,
      storage: flakyStorage,
      nowSeconds: () => 700,
    });
    await expectRunError(flakyRunner.start(batch()), 'PERSISTENCE_FAILED');
    expect(first.requests.map((request) => request.item.itemId)).toEqual(['it_1']);
    expect(await flakyRunner.getProgress('batch_1')).toMatchObject({ completed: 0 });
    expect(values.size).toBe(1);

    const second = recordingTransport(defaultResponse);
    const retryRunner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport: second.transport,
      storage: flakyStorage,
      nowSeconds: () => 800,
    });
    const completed = await retryRunner.resume('batch_1');
    expect(completed).toMatchObject({ status: 'completed', processed: 3 });
    expect(second.requests.map((request) => request.item.itemId)).toEqual(['it_1', 'it_2', 'it_3']);
    expect(second.requests[0].idempotencyKey).toBe(
      await computeSettlementItemIdempotencyKey(await createSettlementBatchPlan(batch()), 'it_1'),
    );

    const failingLoad: SettlementBatchStorage = {
      async load() {
        throw new Error('read failed');
      },
      async save() {},
      async remove() {},
    };
    const loadRunner = new SettlementBatchRunner({ accountId: ACCOUNT, transport: untouchedTransport, storage: failingLoad });
    await expectRunError(loadRunner.resume('batch_1'), 'PERSISTENCE_FAILED');
    await expectRunError(loadRunner.start(batch()), 'PERSISTENCE_FAILED');
    await expectRunError(loadRunner.getProgress('batch_1'), 'PERSISTENCE_FAILED');
  });

  it('rejects corrupt or tampered stored progress on start, resume and status', async () => {
    const { storage, values } = mapStorage();
    const events = createSettlementBatchEvents(() => {});
    const failing = recordingTransport(() => {
      throw new Error('offline');
    });
    const seedRunner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport: failing.transport,
      storage,
      events,
      nowSeconds: () => 900,
    });
    await expectRunError(seedRunner.start(batch()), 'TRANSPORT_FAILED');
    const key = settlementBatchStorageKey(ACCOUNT, 'batch_1');
    const original = values.get(key)!;
    expect(JSON.parse(original)).toMatchObject({ schemaVersion: 1 });
    expect(await seedRunner.getProgress('batch_1')).toMatchObject({ completed: 0 });

    const working = recordingTransport(defaultResponse);
    const runner = new SettlementBatchRunner({ accountId: ACCOUNT, transport: working.transport, storage, events });

    values.set(key, '{not json');
    await expectRunError(runner.resume('batch_1'), 'CORRUPT_PROGRESS');
    await expectRunError(runner.getProgress('batch_1'), 'CORRUPT_PROGRESS');
    await expectRunError(runner.start(batch()), 'CORRUPT_PROGRESS');
    expect(working.requests).toHaveLength(0);

    const parsed = JSON.parse(original) as { progress: { outcomes: Array<Record<string, unknown>>; checkpointDigest: string }; batch: { items: Array<Record<string, unknown>> } };
    const tamperedOutcome = JSON.parse(original);
    tamperedOutcome.progress.outcomes.push({
      seq: 0,
      itemId: 'it_1',
      status: 'settled',
      receiptId: 'rcpt_fake',
      recordedAt: 900,
      previousDigest: '0'.repeat(64),
      digest: 'a'.repeat(64),
    });
    values.set(key, JSON.stringify(tamperedOutcome));
    await expectRunError(runner.resume('batch_1'), 'CORRUPT_PROGRESS');

    const tamperedBatch = JSON.parse(JSON.stringify(parsed));
    tamperedBatch.batch.items[0].amountMinor = '999999';
    values.set(key, JSON.stringify(tamperedBatch));
    await expectRunError(runner.resume('batch_1'), 'CORRUPT_PROGRESS');

    const tamperedCheckpoint = JSON.parse(JSON.stringify(parsed));
    tamperedCheckpoint.progress.checkpointDigest = 'b'.repeat(64);
    values.set(key, JSON.stringify(tamperedCheckpoint));
    await expectRunError(runner.start(batch()), 'CORRUPT_PROGRESS');

    values.set(key, original);
    const resumed = await runner.resume('batch_1');
    expect(resumed.status).toBe('completed');
    expect(resumed.processed).toBe(3);
  });

  it('serialises concurrent runs, validates options and tolerates a failing event sink', async () => {
    const { storage } = mapStorage();
    let release!: (response: SettlementBatchTransportResponse) => void;
    const pending = new Promise<SettlementBatchTransportResponse>((resolve) => {
      release = resolve;
    });
    let notifyStarted!: () => void;
    const transportStarted = new Promise<void>((resolve) => {
      notifyStarted = resolve;
    });
    const { transport } = recordingTransport(async (request) => {
      if (request.item.itemId === 'it_1') {
        notifyStarted();
        return pending;
      }
      return defaultResponse(request);
    });
    const runner = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport,
      storage,
      nowSeconds: () => 1000,
    });
    const firstRun = runner.start(batch());
    await transportStarted;
    await expectRunError(runner.resume('batch_1'), 'RUN_IN_PROGRESS');
    await expectRunError(runner.start(batch()), 'RUN_IN_PROGRESS');
    release({ status: 'settled', receiptId: 'rcpt_it_1' });
    const completed = await firstRun;
    expect(completed.status).toBe('completed');
    expect(await runner.getProgress('batch_1')).toMatchObject({ completed: 3 });

    const validTransport: SettlementBatchTransport = { async settleItem(request) { return defaultResponse(request); } };
    expect(() => new SettlementBatchRunner({ accountId: 'bad id', transport: validTransport })).toThrow(SettlementBatchRunError);
    expect(() => new SettlementBatchRunner({ accountId: ACCOUNT, transport: null as unknown as SettlementBatchTransport })).toThrow(SettlementBatchRunError);
    expect(() => new SettlementBatchRunner({ accountId: ACCOUNT, transport: validTransport, maxItemsPerRun: 0 })).toThrow(SettlementBatchRunError);
    expect(() => new SettlementBatchRunner(null as unknown as { accountId: string; transport: SettlementBatchTransport })).toThrow(SettlementBatchRunError);

    const events = createSettlementBatchEvents(() => {
      throw new Error('stderr closed');
    });
    const resilient = new SettlementBatchRunner({
      accountId: ACCOUNT,
      transport: validTransport,
      events,
      nowSeconds: () => 1100,
    });
    const resilientResult = await resilient.start(batch({ batchId: 'batch_2' }));
    expect(resilientResult.status).toBe('completed');
    expect(events.snapshot()).toMatchObject({
      'settlement_batch.planned': 1,
      'settlement_batch.started': 1,
      'settlement_batch.completed': 1,
    });

    const memory = createMemorySettlementBatchStorage();
    expect(await memory.load('k')).toBeNull();
    await memory.save('k', 'v');
    expect(await memory.load('k')).toBe('v');
    await memory.remove('k');
    expect(await memory.load('k')).toBeNull();

    try {
      await createSettlementBatchPlan(batch({ items: [] }));
      throw new Error('expected invalid batch');
    } catch (error) {
      expect(error).toBeInstanceOf(SettlementBatchError);
      expect((error as SettlementBatchError).code).toBe('INVALID_BATCH');
    }
  });
});
