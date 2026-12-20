import { describe, expect, it } from 'vitest';
import { OPERATOR_COOKIE, STEP_UP_COOKIE } from '@/app/admin/guard';
import {
  createInMemoryOperatorSessionStore,
  createInMemoryStepUpSessionStore,
  createSecurityEvents,
  type Clock,
} from '@/lib/webauthn';
import { ANALYST_DECISION_GENESIS_DIGEST, verifyAnalystDecisionLog } from '../../contracts/receipt_chain/analyst_decision_log';
import {
  AnalystDecisionPortalError,
  createAnalystDecisionPortalEvents,
  createAnalystDecisionState,
  handleGetAnalystDecisionLog,
  handleRecordAnalystDecision,
  handleResolveAnalystRoute,
  normalizeAnalystDecisionJurisdiction,
  parseAnalystDecisionRoutes,
  readAnalystDecisionTenants,
  resolveAnalystDecisionRoute,
  validateAnalystDecisionRoutes,
  type AnalystDecisionPortalDeps,
  type AnalystDecisionRoute,
} from './analyst_decision_log';

const KEY = 'analyst-key-00000001';
const ENV = {
  ANALYST_DECISION_TENANTS: 'tenant-a,tenant-b',
  ANALYST_DECISION_ROUTES:
    'US-CA:us_west:us-west-queue,US:us:us-queue,DE:eu_core:eu-core-queue,*:default:global-queue',
};

interface PortalEntry {
  seq: number;
  decisionId: string;
  batchId: string;
  itemId: string;
  analystId: string;
  decision: string;
  reason?: string;
  at: number;
  previousDigest: string;
  digest: string;
}

interface PortalData {
  tenantId: string;
  jurisdiction: string;
  route: { routeId: string; queue: string; matched: string };
  entry: PortalEntry;
  duplicate?: boolean;
  entries?: PortalEntry[];
  chain: {
    entries: number;
    headDigest: string | null;
    valid: boolean;
    checked: number;
    reason?: string;
    brokenAt?: number;
  };
}

interface PortalErrorBody {
  error: string;
  message?: string;
  [key: string]: unknown;
}

async function dataOf(response: Response): Promise<PortalData> {
  const body = (await response.json()) as { data: PortalData };
  return body.data;
}

async function errorOf(response: Response): Promise<PortalErrorBody> {
  return (await response.json()) as PortalErrorBody;
}

function expectPortalError(action: () => unknown, code: AnalystDecisionPortalError['code']): AnalystDecisionPortalError {
  try {
    action();
  } catch (error) {
    expect(error).toBeInstanceOf(AnalystDecisionPortalError);
    expect((error as AnalystDecisionPortalError).code).toBe(code);
    return error as AnalystDecisionPortalError;
  }
  throw new Error(`expected AnalystDecisionPortalError(${code})`);
}

function decision(overrides: Record<string, unknown> = {}) {
  return {
    decisionId: 'dec_1',
    batchId: 'batch_1',
    itemId: 'item_1',
    analystId: 'analyst_1',
    decision: 'reject',
    reason: 'sanctions match',
    at: 100,
    ...overrides,
  };
}

async function setup(env: Record<string, string | undefined> = ENV) {
  const clock: Clock = { now: () => Date.parse('2026-12-20T10:00:00Z') };
  const operatorSessions = createInMemoryOperatorSessionStore({ clock });
  const stepUpSessions = createInMemoryStepUpSessionStore({ clock });
  const lines: string[] = [];
  const events = createAnalystDecisionPortalEvents((line) => lines.push(line));
  const state = createAnalystDecisionState(env, { events });
  const deps: AnalystDecisionPortalDeps = {
    operatorSessions,
    stepUpSessions,
    events: createSecurityEvents({ write: () => {} }),
    clock,
    analystDecisions: state,
  };

  async function cookiesFor(operatorId: string, stepUp: boolean) {
    const operator = await operatorSessions.issue(operatorId);
    const parts = [`${OPERATOR_COOKIE}=${operator.sessionId}`];
    if (stepUp) {
      const session = await stepUpSessions.issue({ operatorId, credentialId: `cred-${operatorId}` });
      parts.push(`${STEP_UP_COOKIE}=${session.sessionId}`);
    }
    return parts.join('; ');
  }

  const post = (path: string, cookie: string, body: unknown, headers: Record<string, string> = {}) =>
    new Request(`https://portal.test/analyst_decision_log/${path}`, {
      method: 'POST',
      headers: { ...(cookie ? { cookie } : {}), 'content-type': 'application/json', ...headers },
      body: typeof body === 'string' ? body : JSON.stringify(body),
    });

  return { deps, state, events, lines, cookiesFor, post };
}

describe('analyst decision log portal endpoints', () => {
  it('requires step-up and an idempotency key, records a routed decision and replays retries', async () => {
    const { deps, state, events, lines, cookiesFor, post } = await setup();
    const sessionOnly = await cookiesFor('op-1', false);
    const stepped = await cookiesFor('op-1', true);
    const body = { tenantId: 'tenant-a', jurisdiction: 'us-ca', decision: decision() };

    const denied = await handleRecordAnalystDecision(
      post('record', sessionOnly, body, { 'idempotency-key': KEY }),
      deps,
    );
    expect(denied.status).toBe(403);
    expect((await errorOf(denied)).error).toBe('STEP_UP_REQUIRED');

    const noKey = await handleRecordAnalystDecision(post('record', stepped, body), deps);
    expect(noKey.status).toBe(400);
    expect((await errorOf(noKey)).error).toBe('IDEMPOTENCY_KEY_REQUIRED');

    const first = await handleRecordAnalystDecision(
      post('record', stepped, body, { 'idempotency-key': KEY }),
      deps,
    );
    expect(first.status).toBe(200);
    const firstBody = await first.json();
    const data = (firstBody as { data: PortalData }).data;
    expect(data).toMatchObject({
      tenantId: 'tenant-a',
      jurisdiction: 'US-CA',
      route: { routeId: 'us_west', queue: 'us-west-queue', matched: 'region' },
      entry: {
        seq: 0,
        decisionId: 'dec_1',
        batchId: 'batch_1',
        itemId: 'item_1',
        analystId: 'analyst_1',
        decision: 'reject',
        reason: 'sanctions match',
        at: 100,
        previousDigest: ANALYST_DECISION_GENESIS_DIGEST,
      },
      chain: { entries: 1 },
    });
    expect(data.entry.digest).toMatch(/^[0-9a-f]{64}$/);
    expect(data.chain.headDigest).toBe(data.entry.digest);
    expect(data.duplicate).toBeUndefined();

    // Same key and same body (even with reordered keys/whitespace) replays the first response.
    const retry = await handleRecordAnalystDecision(
      post(
        'record',
        stepped,
        {
          decision: {
            at: 100,
            reason: '  sanctions match  ',
            decision: 'reject',
            analystId: 'analyst_1',
            itemId: 'item_1',
            batchId: 'batch_1',
            decisionId: 'dec_1',
          },
          jurisdiction: 'us-ca',
          tenantId: 'tenant-a',
        },
        { 'idempotency-key': KEY },
      ),
      deps,
    );
    expect(retry.status).toBe(200);
    expect(retry.headers.get('idempotent-replayed')).toBe('true');
    expect(await retry.json()).toEqual(firstBody);

    const reused = await handleRecordAnalystDecision(
      post('record', stepped, {
        tenantId: 'tenant-a',
        jurisdiction: 'US-CA',
        decision: decision({ reason: 'different rationale' }),
      }, { 'idempotency-key': KEY }),
      deps,
    );
    expect(reused.status).toBe(409);
    expect((await errorOf(reused)).error).toBe('IDEMPOTENCY_KEY_REUSED');

    // New key, same decision: acknowledged as a duplicate and not appended twice.
    const duplicate = await handleRecordAnalystDecision(
      post('record', stepped, body, { 'idempotency-key': 'analyst-key-00000002' }),
      deps,
    );
    expect(duplicate.status).toBe(200);
    const duplicateData = await dataOf(duplicate);
    expect(duplicateData).toMatchObject({ duplicate: true, entry: { seq: 0 }, chain: { entries: 1 } });
    expect(duplicateData.chain.headDigest).toBe(data.entry.digest);

    const conflict = await handleRecordAnalystDecision(
      post('record', stepped, {
        tenantId: 'tenant-a',
        jurisdiction: 'US-CA',
        decision: decision({ reason: 'other rationale' }),
      }, { 'idempotency-key': 'analyst-key-00000003' }),
      deps,
    );
    expect(conflict.status).toBe(409);
    expect(await errorOf(conflict)).toMatchObject({
      error: 'DECISION_CONFLICT',
      decisionId: 'dec_1',
      routeId: 'us_west',
    });

    const routeConflict = await handleRecordAnalystDecision(
      post('record', stepped, {
        tenantId: 'tenant-a',
        jurisdiction: 'US',
        decision: decision(),
      }, { 'idempotency-key': 'analyst-key-00000004' }),
      deps,
    );
    expect(routeConflict.status).toBe(409);
    expect(await errorOf(routeConflict)).toMatchObject({ error: 'DECISION_CONFLICT', routeId: 'us_west' });

    expect(state.logs.get('tenant-a:us_west')).toHaveLength(1);
    expect(state.decisions.size).toBe(1);
    expect(events.snapshot()).toMatchObject({
      'analyst_decision_log.recorded': 1,
      'analyst_decision_log.record_replayed': 1,
      'analyst_decision_log.record_rejected.IDEMPOTENCY_KEY_REUSED': 1,
      'analyst_decision_log.record_rejected.DECISION_CONFLICT': 2,
    });
    expect(lines.every((line) => JSON.parse(line).service === 'analyst-decision-log')).toBe(true);
    expect(lines.some((line) => line.includes('sanctions match'))).toBe(false);
  });

  it('resolves exact region, country, wildcard routes and enforces operator/tenant access', async () => {
    const { deps, cookiesFor, post } = await setup();
    const operator = await cookiesFor('op-2', false);

    const region = await handleResolveAnalystRoute(post('resolve', operator, { tenantId: 'tenant-a', jurisdiction: ' us-ca ' }), deps);
    expect(region.status).toBe(200);
    expect((await dataOf(region)).route).toEqual({ routeId: 'us_west', queue: 'us-west-queue', matched: 'region' });

    expect((await dataOf(
      await handleResolveAnalystRoute(post('resolve', operator, { tenantId: 'tenant-a', jurisdiction: 'US-TX' }), deps),
    )).route).toEqual({ routeId: 'us', queue: 'us-queue', matched: 'country' });
    expect((await dataOf(
      await handleResolveAnalystRoute(post('resolve', operator, { tenantId: 'tenant-a', jurisdiction: 'DE' }), deps),
    )).route).toEqual({ routeId: 'eu_core', queue: 'eu-core-queue', matched: 'country' });
    expect((await dataOf(
      await handleResolveAnalystRoute(post('resolve', operator, { tenantId: 'tenant-a', jurisdiction: 'FR' }), deps),
    )).route).toEqual({ routeId: 'default', queue: 'global-queue', matched: 'default' });

    const anonymous = await handleResolveAnalystRoute(post('resolve', '', { tenantId: 'tenant-a', jurisdiction: 'DE' }), deps);
    expect(anonymous.status).toBe(401);
    const unknownTenant = await handleResolveAnalystRoute(post('resolve', operator, { tenantId: 'tenant-z', jurisdiction: 'DE' }), deps);
    expect(unknownTenant.status).toBe(404);
    expect((await errorOf(unknownTenant)).error).toBe('UNKNOWN_TENANT');
    const badTenant = await handleResolveAnalystRoute(post('resolve', operator, { tenantId: 'bad tenant', jurisdiction: 'DE' }), deps);
    expect(badTenant.status).toBe(422);
    expect((await errorOf(badTenant)).error).toBe('INVALID_TENANT');
    const badJurisdiction = await handleResolveAnalystRoute(post('resolve', operator, { tenantId: 'tenant-a', jurisdiction: 'USA' }), deps);
    expect(badJurisdiction.status).toBe(422);
    expect((await errorOf(badJurisdiction)).error).toBe('INVALID_JURISDICTION');

    const noFallback = await setup({ ANALYST_DECISION_TENANTS: 'tenant-a', ANALYST_DECISION_ROUTES: 'US:us:us-queue' });
    const unrouted = await handleResolveAnalystRoute(
      noFallback.post('resolve', await noFallback.cookiesFor('op-2', false), { tenantId: 'tenant-a', jurisdiction: 'FR' }),
      noFallback.deps,
    );
    expect(unrouted.status).toBe(422);
    expect(await errorOf(unrouted)).toMatchObject({ error: 'JURISDICTION_UNROUTED', jurisdiction: 'FR' });

    expect(normalizeAnalystDecisionJurisdiction('us-tx')).toBe('US-TX');
    expect(parseAnalystDecisionRoutes('US-CA:us_west:us-west-queue, us:us:us-queue')).toEqual([
      { jurisdiction: 'US-CA', routeId: 'us_west', queue: 'us-west-queue' },
      { jurisdiction: 'US', routeId: 'us', queue: 'us-queue' },
    ]);
    expect(readAnalystDecisionTenants(' tenant-a , tenant-b ')).toEqual(new Set(['tenant-a', 'tenant-b']));
    for (const bad of ['USA', 'U1', 'US-', '', null]) {
      expectPortalError(() => resolveAnalystDecisionRoute([{ jurisdiction: 'US', routeId: 'us', queue: 'us-queue' }], bad), 'INVALID_JURISDICTION');
    }
    expectPortalError(
      () => resolveAnalystDecisionRoute([{ jurisdiction: 'US', routeId: 'us', queue: 'us-queue' }], 'FR'),
      'JURISDICTION_UNROUTED',
    );
    for (const raw of ['US', 'US:us', 'US::queue', 'US:us:queue,us:us2:queue2']) {
      expectPortalError(() => parseAnalystDecisionRoutes(raw), 'INVALID_ROUTE');
    }
    for (const invalidRoutes of [
      [{ jurisdiction: 'USA', routeId: 'us', queue: 'q' }],
      [{ jurisdiction: 'US', routeId: 'bad id', queue: 'q' }],
      [{ jurisdiction: 'US', routeId: 'us', queue: '' }],
      [null],
      'not-array',
    ]) {
      expectPortalError(
        () => validateAnalystDecisionRoutes(invalidRoutes as unknown as AnalystDecisionRoute[]),
        'INVALID_ROUTE',
      );
    }
    expectPortalError(() => readAnalystDecisionTenants('ok,not ok'), 'INVALID_TENANT');
  });

  it('keeps per-route chains, refuses out-of-order decisions and verifies logs on read', async () => {
    const { deps, state, events, cookiesFor, post } = await setup();
    const admin = await cookiesFor('op-1', true);
    const operator = await cookiesFor('op-2', false);
    const record = (key: string, body: Record<string, unknown>) =>
      handleRecordAnalystDecision(post('record', admin, body, { 'idempotency-key': key }), deps);

    const us1 = await dataOf(await record('analyst-key-00000101', {
      tenantId: 'tenant-a', jurisdiction: 'US-CA', decision: decision({ decisionId: 'dec_1', at: 100 }),
    }));
    const us2 = await dataOf(await record('analyst-key-00000102', {
      tenantId: 'tenant-a',
      jurisdiction: 'US-CA',
      decision: decision({ decisionId: 'dec_2', decision: 'approve', reason: undefined, at: 110 }),
    }));
    const eu = await dataOf(await record('analyst-key-00000103', {
      tenantId: 'tenant-a',
      jurisdiction: 'DE',
      decision: decision({ decisionId: 'dec_eu', decision: 'hold', at: 105 }),
    }));
    const us = await dataOf(await record('analyst-key-00000104', {
      tenantId: 'tenant-a',
      jurisdiction: 'US-TX',
      decision: decision({ decisionId: 'dec_us', decision: 'release', at: 100 }),
    }));
    expect(us1.entry).toMatchObject({ seq: 0, previousDigest: ANALYST_DECISION_GENESIS_DIGEST });
    expect(us2.entry).toMatchObject({ seq: 1, previousDigest: us1.entry.digest });
    expect(us2.entry).not.toHaveProperty('reason');
    expect(eu.entry).toMatchObject({ seq: 0, previousDigest: ANALYST_DECISION_GENESIS_DIGEST });
    expect(us.entry).toMatchObject({ seq: 0, previousDigest: ANALYST_DECISION_GENESIS_DIGEST });
    expect(us.route).toMatchObject({ routeId: 'us', matched: 'country' });

    const outOfOrder = await record('analyst-key-00000105', {
      tenantId: 'tenant-a',
      jurisdiction: 'US-CA',
      decision: decision({ decisionId: 'dec_older', at: 99 }),
    });
    expect(outOfOrder.status).toBe(409);
    expect(await errorOf(outOfOrder)).toMatchObject({
      error: 'DECISION_OUT_OF_ORDER',
      lastAt: 110,
      at: 99,
    });
    const sameTime = await dataOf(await record('analyst-key-00000106', {
      tenantId: 'tenant-a',
      jurisdiction: 'US-CA',
      decision: decision({ decisionId: 'dec_3', decision: 'hold', at: 110 }),
    }));
    expect(sameTime.entry.seq).toBe(2);

    const usLog = await handleGetAnalystDecisionLog(
      post('get', operator, { tenantId: 'tenant-a', jurisdiction: 'US-CA' }),
      deps,
    );
    expect(usLog.status).toBe(200);
    const usLogData = await dataOf(usLog);
    expect(usLogData.entry).toBeUndefined();
    expect(usLogData.entries?.map((entry) => entry.decisionId)).toEqual(['dec_1', 'dec_2', 'dec_3']);
    expect(usLogData.route).toEqual({ routeId: 'us_west', queue: 'us-west-queue', matched: 'region' });
    expect(usLogData.chain).toMatchObject({
      entries: 3,
      headDigest: usLogData.entries?.[2].digest,
      valid: true,
      checked: 3,
    });

    const euLog = await dataOf(
      await handleGetAnalystDecisionLog(post('get', operator, { tenantId: 'tenant-a', jurisdiction: 'DE' }), deps),
    );
    expect(euLog.entries?.map((entry) => entry.decisionId)).toEqual(['dec_eu']);
    expect(euLog.chain).toMatchObject({ entries: 1, valid: true, checked: 1 });

    const emptyLog = await dataOf(
      await handleGetAnalystDecisionLog(post('get', operator, { tenantId: 'tenant-a', jurisdiction: 'FR' }), deps),
    );
    expect(emptyLog.route).toMatchObject({ routeId: 'default', matched: 'default' });
    expect(emptyLog.entries).toEqual([]);
    expect(emptyLog.chain).toEqual({
      entries: 0,
      headDigest: null,
      valid: true,
      checked: 0,
    });

    const stored = state.logs.get('tenant-a:us_west');
    expect(stored).toHaveLength(3);
    expect(await verifyAnalystDecisionLog(stored ?? [])).toEqual({ valid: true, checked: 3 });
    // Tampering with stored history is reported by the read endpoint and logged as invalid.
    state.logs.set('tenant-a:us_west', [
      { ...stored![0], decision: 'approve' },
      stored![1],
      stored![2],
    ]);
    const tampered = await dataOf(
      await handleGetAnalystDecisionLog(post('get', operator, { tenantId: 'tenant-a', jurisdiction: 'US-CA' }), deps),
    );
    expect(tampered.chain).toMatchObject({ valid: false, reason: 'digest', brokenAt: 0 });
    expect(events.snapshot()['analyst_decision_log.log_invalid.digest']).toBe(1);
    expect(events.snapshot()['analyst_decision_log.log_viewed']).toBe(3);
    expect(events.snapshot()['analyst_decision_log.record_rejected.DECISION_OUT_OF_ORDER']).toBe(1);
  });

  it('validates requests, enforces body limits and deduplicates concurrent idempotent and distinct records', async () => {
    const { deps, state, events, cookiesFor, post } = await setup();
    const admin = await cookiesFor('op-1', true);
    const anonymous = await handleRecordAnalystDecision(post('record', '', { tenantId: 'tenant-a' }, { 'idempotency-key': KEY }), deps);
    expect(anonymous.status).toBe(401);

    const invalidJson = await handleRecordAnalystDecision(
      post('record', admin, 'not-json', { 'idempotency-key': 'analyst-key-00000201' }),
      deps,
    );
    expect(invalidJson.status).toBe(400);
    expect((await errorOf(invalidJson)).error).toBe('INVALID_INPUT');
    const tooLarge = await handleRecordAnalystDecision(
      post('record', admin, 'x'.repeat(9_000), { 'idempotency-key': 'analyst-key-00000202' }),
      deps,
    );
    expect(tooLarge.status).toBe(413);
    expect((await errorOf(tooLarge)).error).toBe('BODY_TOO_LARGE');

    const invalidDecisions = [
      decision({ decision: 'reject', reason: undefined }),
      decision({ decision: 'maybe' }),
      decision({ decisionId: 'bad id' }),
      decision({ at: -1 }),
      decision({ reason: 'x'.repeat(501) }),
    ];
    for (const [index, invalid] of invalidDecisions.entries()) {
      const response = await handleRecordAnalystDecision(
        post('record', admin, {
          tenantId: 'tenant-a',
          jurisdiction: 'US-CA',
          decision: invalid,
        }, { 'idempotency-key': `analyst-key-0000030${index}` }),
        deps,
      );
      expect(response.status).toBe(422);
      expect((await errorOf(response)).error).toBe('INVALID_DECISION');
    }

    const unknownTenant = await handleRecordAnalystDecision(
      post('record', admin, { tenantId: 'tenant-z', jurisdiction: 'US-CA', decision: decision() }, { 'idempotency-key': 'analyst-key-00000401' }),
      deps,
    );
    expect(unknownTenant.status).toBe(404);
    expect((await errorOf(unknownTenant)).error).toBe('UNKNOWN_TENANT');
    const badTenant = await handleRecordAnalystDecision(
      post('record', admin, { tenantId: 'bad tenant', jurisdiction: 'US-CA', decision: decision() }, { 'idempotency-key': 'analyst-key-00000402' }),
      deps,
    );
    expect(badTenant.status).toBe(422);
    expect((await errorOf(badTenant)).error).toBe('INVALID_TENANT');
    expect(state.logs.size).toBe(0);

    const body = { tenantId: 'tenant-a', jurisdiction: 'US-CA', decision: decision({ decisionId: 'dec_race', at: 100 }) };
    const concurrentSameKey = await Promise.all([
      handleRecordAnalystDecision(post('record', admin, body, { 'idempotency-key': 'analyst-key-00000501' }), deps),
      handleRecordAnalystDecision(post('record', admin, body, { 'idempotency-key': 'analyst-key-00000501' }), deps),
    ]);
    expect(concurrentSameKey.map((response) => response.status)).toEqual([200, 200]);
    const headers = concurrentSameKey.map((response) => response.headers.get('idempotent-replayed'));
    expect(headers.filter((value) => value === 'true')).toHaveLength(1);
    expect(state.logs.get('tenant-a:us_west')).toHaveLength(1);

    const distinct = [
      { tenantId: 'tenant-a', jurisdiction: 'US-CA', decision: decision({ decisionId: 'dec_a', decision: 'approve', reason: undefined, at: 120 }) },
      { tenantId: 'tenant-a', jurisdiction: 'US-CA', decision: decision({ decisionId: 'dec_b', decision: 'hold', at: 120 }) },
    ];
    const concurrentDistinct = await Promise.all(
      distinct.map((payload, index) =>
        handleRecordAnalystDecision(
          post('record', admin, payload, { 'idempotency-key': `analyst-key-0000060${index}` }),
          deps,
        ),
      ),
    );
    expect(concurrentDistinct.map((response) => response.status)).toEqual([200, 200]);
    const chain = state.logs.get('tenant-a:us_west') ?? [];
    expect(chain).toHaveLength(3);
    expect(new Set(chain.map((entry) => entry.decisionId))).toEqual(new Set(['dec_race', 'dec_a', 'dec_b']));
    expect(await verifyAnalystDecisionLog(chain)).toEqual({ valid: true, checked: 3 });

    const oversizedQuery = await handleResolveAnalystRoute(
      post('resolve', await cookiesFor('op-2', false), 'x'.repeat(2_000)),
      deps,
    );
    expect(oversizedQuery.status).toBe(413);

    const throwingState = {
      ...state,
      events: {
        emit: () => {
          throw new Error('sink down');
        },
        snapshot: () => ({}),
      },
    };
    const resilientDeps: AnalystDecisionPortalDeps = { ...deps, analystDecisions: throwingState };
    const resilient = await handleRecordAnalystDecision(
      post('record', admin, {
        tenantId: 'tenant-b',
        jurisdiction: 'DE',
        decision: decision({ decisionId: 'dec_resilient' }),
      }, { 'idempotency-key': 'analyst-key-00000701' }),
      resilientDeps,
    );
    expect(resilient.status).toBe(200);

    const failingWrite = createAnalystDecisionPortalEvents(() => {
      throw new Error('stdout closed');
    });
    expect(() => failingWrite.emit({ name: 'analyst_decision_log.recorded' })).not.toThrow();
    expect(failingWrite.snapshot()).toEqual({ 'analyst_decision_log.recorded': 1 });
    expect(events.snapshot()).toMatchObject({
      'analyst_decision_log.recorded': 3,
      'analyst_decision_log.record_replayed': 1,
      'analyst_decision_log.record_rejected.INVALID_DECISION': invalidDecisions.length,
    });
  });
});
