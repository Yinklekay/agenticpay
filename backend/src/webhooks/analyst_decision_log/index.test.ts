import { describe, expect, it } from 'vitest';
import {
  ANALYST_DECISION_GENESIS_DIGEST,
  verifyAnalystDecisionLog,
} from '../../../../contracts/receipt_chain/analyst_decision_log.js';
import {
  ANALYST_DECISION_RECORDED_EVENT,
  ANALYST_DECISION_SIGNATURE_HEADER,
  AnalystDecisionRoutingError,
  AnalystDecisionWebhook,
  createAnalystDecisionLogEvents,
  normalizeAnalystDecisionJurisdiction,
  parseAnalystDecisionRoutes,
  parseAnalystDecisionSecrets,
  resolveAnalystDecisionRoute,
  signAnalystDecisionPayload,
  validateAnalystDecisionRoutes,
  verifyAnalystDecisionSignature,
  type AnalystDecisionRoute,
  type AnalystDecisionWebhookResult,
} from './index.js';

interface EntryView {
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

interface DataView {
  tenantId: string;
  jurisdiction: string;
  route: { routeId: string; queue: string; matched: string };
  entry: EntryView;
  duplicate?: boolean;
  chain: { entries: number; headDigest: string };
}

function dataOf(result: AnalystDecisionWebhookResult): DataView {
  return result.body.data as DataView;
}

const SECRET = 'a'.repeat(40);
const NOW = 1_800_000_000_000;

const ROUTES: readonly AnalystDecisionRoute[] = [
  { jurisdiction: 'US-CA', routeId: 'us_west', queue: 'us-west-queue' },
  { jurisdiction: 'US', routeId: 'us', queue: 'us-queue' },
  { jurisdiction: 'DE', routeId: 'eu_core', queue: 'eu-core-queue' },
  { jurisdiction: '*', routeId: 'default', queue: 'global-queue' },
];

let nextEvent = 1;

function delivery(
  data: Record<string, unknown>,
  options: { secret?: string; id?: string; timestamp?: number; type?: string } = {},
) {
  const payload = JSON.stringify({
    id: options.id ?? `evt_${nextEvent++}`,
    type: options.type ?? ANALYST_DECISION_RECORDED_EVENT,
    data,
  });
  const timestamp = options.timestamp ?? Math.floor(NOW / 1000);
  return { payload, signature: signAnalystDecisionPayload(options.secret ?? SECRET, payload, timestamp) };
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

function decisionData(overrides: Record<string, unknown> = {}) {
  return {
    tenantId: 'tenant_1',
    jurisdiction: 'US-CA',
    decision: decision(),
    ...overrides,
  };
}

function receiver(routes: readonly AnalystDecisionRoute[] = ROUTES) {
  const lines: string[] = [];
  const events = createAnalystDecisionLogEvents((line) => lines.push(line));
  const webhook = new AnalystDecisionWebhook({
    secrets: [SECRET],
    routes,
    now: () => NOW,
    events,
  });
  return { webhook, events, lines };
}

function expectRoutingCode(action: () => unknown, code: AnalystDecisionRoutingError['code']): AnalystDecisionRoutingError {
  try {
    action();
  } catch (error) {
    expect(error).toBeInstanceOf(AnalystDecisionRoutingError);
    expect((error as AnalystDecisionRoutingError).code).toBe(code);
    return error as AnalystDecisionRoutingError;
  }
  throw new Error(`expected AnalystDecisionRoutingError(${code})`);
}

describe('jurisdictional routing', () => {
  it('resolves exact region, country, wildcard and refuses unrouted jurisdictions', () => {
    expect(normalizeAnalystDecisionJurisdiction(' us-ca ')).toBe('US-CA');
    expect(resolveAnalystDecisionRoute(ROUTES, 'US-CA')).toEqual({
      jurisdiction: 'US-CA',
      routeId: 'us_west',
      queue: 'us-west-queue',
      matched: 'region',
    });
    expect(resolveAnalystDecisionRoute(ROUTES, 'us-tx')).toMatchObject({
      jurisdiction: 'US-TX',
      routeId: 'us',
      queue: 'us-queue',
      matched: 'country',
    });
    expect(resolveAnalystDecisionRoute(ROUTES, 'DE')).toMatchObject({
      routeId: 'eu_core',
      queue: 'eu-core-queue',
      matched: 'country',
    });
    expect(resolveAnalystDecisionRoute(ROUTES, 'FR')).toMatchObject({
      jurisdiction: 'FR',
      routeId: 'default',
      queue: 'global-queue',
      matched: 'default',
    });

    const unrouted = expectRoutingCode(
      () => resolveAnalystDecisionRoute(ROUTES.filter((route) => route.jurisdiction !== '*'), 'FR'),
      'JURISDICTION_UNROUTED',
    );
    expect(unrouted.details).toEqual({ jurisdiction: 'FR' });
    for (const bad of ['USA', 'U1', 'US-', 'US-CALIFORNIA', '', null, 42]) {
      expectRoutingCode(() => resolveAnalystDecisionRoute(ROUTES, bad), 'INVALID_JURISDICTION');
    }
  });

  it('parses and validates route configuration', () => {
    expect(parseAnalystDecisionRoutes('US-CA:us_west:us-west-queue, us:us:us-queue,*:default:global-queue')).toEqual([
      { jurisdiction: 'US-CA', routeId: 'us_west', queue: 'us-west-queue' },
      { jurisdiction: 'US', routeId: 'us', queue: 'us-queue' },
      { jurisdiction: '*', routeId: 'default', queue: 'global-queue' },
    ]);
    expect(parseAnalystDecisionRoutes('')).toEqual([]);
    expect(parseAnalystDecisionRoutes(undefined)).toEqual([]);
    expect(Object.isFrozen(parseAnalystDecisionRoutes('US:us:us-queue'))).toBe(true);
    expect(parseAnalystDecisionSecrets(`short,${SECRET}, ${'b'.repeat(32)} `)).toEqual([
      SECRET,
      'b'.repeat(32),
    ]);

    for (const raw of ['US', 'US:us', 'US:us:queue:extra', 'US::queue', 'US:us:queue, us:us2:queue2']) {
      expectRoutingCode(() => parseAnalystDecisionRoutes(raw), 'INVALID_ROUTE');
    }
    for (const bad of [
      [{ jurisdiction: 'USA', routeId: 'us', queue: 'q' }],
      [{ jurisdiction: 'US', routeId: 'bad id', queue: 'q' }],
      [{ jurisdiction: 'US', routeId: 'us', queue: '' }],
      [{ jurisdiction: 'US', routeId: 'us', queue: 'q' }, { jurisdiction: 'us', routeId: 'us2', queue: 'q2' }],
      [null],
      'not-array',
    ]) {
      expectRoutingCode(() => validateAnalystDecisionRoutes(bad as unknown as AnalystDecisionRoute[]), 'INVALID_ROUTE');
    }
  });
});

describe('analyst decision log webhook', () => {
  it('verifies signed decisions, routes them into per-route chains and handles replays', async () => {
    const { webhook, events, lines } = receiver();
    const first = delivery(decisionData());
    const applied = await webhook.handle(first.payload, first.signature);
    expect(applied.status).toBe(200);
    expect(applied.duplicate).toBeUndefined();
    const data = dataOf(applied);
    expect(data).toMatchObject({
      tenantId: 'tenant_1',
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
    expect(data.route).not.toHaveProperty('jurisdiction');

    const sameEvent = await webhook.handle(first.payload, first.signature);
    expect(sameEvent).toMatchObject({ status: 200, duplicate: true, body: applied.body });

    // New event id, same decision content: acknowledged as a decision duplicate, not appended.
    const duplicate = delivery(decisionData());
    const duplicateResult = await webhook.handle(duplicate.payload, duplicate.signature);
    expect(duplicateResult).toMatchObject({
      status: 200,
      duplicate: true,
      body: { data: { duplicate: true, entry: { seq: 0 }, chain: { entries: 1 } } },
    });
    const duplicateData = dataOf(duplicateResult);
    expect(duplicateData.route).toMatchObject({ routeId: 'us_west' });
    expect(duplicateData.chain.headDigest).toBe(data.entry.digest);

    // Same decision id with different content or a different route is a conflict.
    const conflict = delivery(decisionData({ decision: decision({ reason: 'other rationale' }) }));
    const conflictResult = await webhook.handle(conflict.payload, conflict.signature);
    expect(conflictResult).toMatchObject({
      status: 409,
      body: { error: { code: 'DECISION_CONFLICT', decisionId: 'dec_1', routeId: 'us_west' } },
    });
    const routeConflict = delivery(decisionData({ jurisdiction: 'US' }));
    expect(await webhook.handle(routeConflict.payload, routeConflict.signature)).toMatchObject({
      status: 409,
      body: { error: { code: 'DECISION_CONFLICT', routeId: 'us_west' } },
    });

    const second = delivery(decisionData({
      decision: decision({ decisionId: 'dec_2', decision: 'approve', reason: undefined, at: 110 }),
    }));
    const secondResult = await webhook.handle(second.payload, second.signature);
    expect(secondResult.status).toBe(200);
    const secondData = dataOf(secondResult);
    expect(secondData.entry).toMatchObject({ seq: 1, previousDigest: data.entry.digest, decision: 'approve' });
    expect(secondData.entry).not.toHaveProperty('reason');

    const eu = delivery(decisionData({
      jurisdiction: 'DE',
      decision: decision({ decisionId: 'dec_eu', at: 105 }),
    }));
    const euResult = await webhook.handle(eu.payload, eu.signature);
    expect(euResult.status).toBe(200);
    const euData = dataOf(euResult);
    expect(euData.route).toMatchObject({ routeId: 'eu_core', queue: 'eu-core-queue', matched: 'country' });
    expect(euData.entry).toMatchObject({ seq: 0, previousDigest: ANALYST_DECISION_GENESIS_DIGEST });

    const usWest = webhook.entriesFor('tenant_1', 'us_west');
    expect(usWest.map((entry) => entry.decisionId)).toEqual(['dec_1', 'dec_2']);
    expect(Object.isFrozen(usWest)).toBe(true);
    expect(Object.isFrozen(usWest[0])).toBe(true);
    expect(await verifyAnalystDecisionLog(usWest)).toEqual({ valid: true, checked: 2 });
    const euEntries = webhook.entriesFor('tenant_1', 'eu_core');
    expect(await verifyAnalystDecisionLog(euEntries)).toEqual({ valid: true, checked: 1 });
    expect(webhook.entriesFor('tenant_1', 'missing')).toEqual([]);

    const duplicateEvents = lines
      .map((line) => JSON.parse(line) as { event?: string; duplicateKind?: string })
      .filter((event) => event.event === 'analyst_decision_log.webhook_duplicate');
    expect(duplicateEvents.map((event) => event.duplicateKind)).toEqual(['event', 'decision']);
    expect(events.snapshot()).toMatchObject({
      'analyst_decision_log.webhook_applied': 3,
      'analyst_decision_log.webhook_duplicate': 2,
      'analyst_decision_log.webhook_refused.DECISION_CONFLICT': 2,
    });
    expect(lines.every((line) => JSON.parse(line).service === 'analyst-decision-log')).toBe(true);
    // The analyst rationale is in the response entry but never in logs.
    expect(lines.some((line) => line.includes('sanctions match'))).toBe(false);
  });

  it('rejects invalid tenants, unrouted jurisdictions, invalid decisions and out-of-order timestamps', async () => {
    const { webhook, events } = receiver();
    for (const tenantId of [undefined, '', 'bad tenant']) {
      const body = delivery(decisionData({ tenantId }));
      expect(await webhook.handle(body.payload, body.signature)).toMatchObject({
        status: 422,
        body: { error: { code: 'INVALID_TENANT' } },
      });
    }

    const invalidJurisdiction = delivery(decisionData({ jurisdiction: 'USA' }));
    expect(await webhook.handle(invalidJurisdiction.payload, invalidJurisdiction.signature)).toMatchObject({
      status: 422,
      body: { error: { code: 'INVALID_JURISDICTION' } },
    });

    const narrow = receiver([{ jurisdiction: 'US', routeId: 'us', queue: 'us-queue' }]);
    const unrouted = delivery(decisionData({ jurisdiction: 'FR' }));
    expect(await narrow.webhook.handle(unrouted.payload, unrouted.signature)).toMatchObject({
      status: 422,
      body: { error: { code: 'JURISDICTION_UNROUTED', jurisdiction: 'FR' } },
    });

    for (const invalidDecision of [
      null,
      decision({ decision: 'reject', reason: undefined }),
      decision({ decision: 'unknown' }),
      decision({ decisionId: 'bad id' }),
      decision({ at: -1 }),
      decision({ reason: 'x'.repeat(501) }),
    ]) {
      const body = delivery(decisionData({ decision: invalidDecision }));
      const result = await webhook.handle(body.payload, body.signature);
      expect(result).toMatchObject({ status: 422, body: { error: { code: 'INVALID_DECISION' } } });
      expect(typeof (result.body.error as { message?: unknown }).message).toBe('string');
    }

    const at200 = delivery(decisionData({ decision: decision({ decisionId: 'dec_late', at: 200 }) }));
    expect((await webhook.handle(at200.payload, at200.signature)).status).toBe(200);
    const older = delivery(decisionData({ decision: decision({ decisionId: 'dec_older', at: 199 }) }));
    const outOfOrder = await webhook.handle(older.payload, older.signature);
    expect(outOfOrder).toMatchObject({
      status: 409,
      body: { error: { code: 'DECISION_OUT_OF_ORDER', lastAt: 200, at: 199 } },
    });
    // Equal timestamps are allowed and the refused event stays refused on replay.
    const sameTime = delivery(decisionData({ decision: decision({ decisionId: 'dec_same', at: 200 }) }));
    expect((await webhook.handle(sameTime.payload, sameTime.signature)).status).toBe(200);
    const replayRefusal = await webhook.handle(older.payload, older.signature);
    expect(replayRefusal).toMatchObject({ status: 409, duplicate: true });

    // Another route has its own chain and accepts the older timestamp.
    const otherRoute = delivery(decisionData({
      jurisdiction: 'DE',
      decision: decision({ decisionId: 'dec_older', at: 199 }),
    }));
    expect((await webhook.handle(otherRoute.payload, otherRoute.signature)).status).toBe(200);

    expect(narrow.events.snapshot()['analyst_decision_log.route_rejected.JURISDICTION_UNROUTED']).toBe(1);
    expect(events.snapshot()).toMatchObject({
      'analyst_decision_log.route_rejected.INVALID_JURISDICTION': 1,
      'analyst_decision_log.webhook_refused.DECISION_OUT_OF_ORDER': 1,
    });
  });

  it('checks signatures, size, envelope shape, unknown types and custom strategies', async () => {
    const { webhook, events } = receiver();
    const valid = delivery(decisionData());

    expect(await webhook.handle(valid.payload, signAnalystDecisionPayload('x'.repeat(40), valid.payload, Math.floor(NOW / 1000)))).toMatchObject({
      status: 401,
      body: { error: { code: 'INVALID_SIGNATURE' } },
    });
    const stale = delivery(decisionData(), { timestamp: Math.floor(NOW / 1000) - 1000 });
    expect((await webhook.handle(stale.payload, stale.signature)).status).toBe(401);
    expect((await webhook.handle(valid.payload, undefined)).status).toBe(401);
    expect((await webhook.handle(valid.payload, 't=123,v1=bad')).status).toBe(401);
    expect((await webhook.handle(valid.payload, undefined)).body).toEqual({
      error: { code: 'INVALID_SIGNATURE' },
    });
    expect(await webhook.handle(`${valid.payload}${' '.repeat(20_000)}`, valid.signature)).toMatchObject({
      status: 413,
      body: { error: { code: 'REQUEST_TOO_LARGE' } },
    });

    const unconfigured = new AnalystDecisionWebhook({ secrets: [], routes: ROUTES, now: () => NOW });
    expect((await unconfigured.handle(valid.payload, valid.signature)).status).toBe(503);

    const badJson = 'not-json';
    const badJsonSignature = signAnalystDecisionPayload(SECRET, badJson, Math.floor(NOW / 1000));
    expect(await webhook.handle(badJson, badJsonSignature)).toMatchObject({
      status: 400,
      body: { error: { code: 'INVALID_JSON' } },
    });

    const badEnvelope = JSON.stringify({ id: 'bad id', type: ANALYST_DECISION_RECORDED_EVENT, data: {} });
    expect(
      await webhook.handle(
        badEnvelope,
        signAnalystDecisionPayload(SECRET, badEnvelope, Math.floor(NOW / 1000)),
      ),
    ).toMatchObject({ status: 400, body: { error: { code: 'INVALID_EVENT' } } });

    const unknownType = delivery(decisionData(), { id: 'evt_unknown', type: 'analyst.decision.other' });
    const unknownResult = await webhook.handle(unknownType.payload, unknownType.signature);
    expect(unknownResult).toMatchObject({
      status: 400,
      body: { error: { code: 'INVALID_EVENT', reason: 'unknown_type' } },
    });
    expect(await webhook.handle(unknownType.payload, unknownType.signature)).toMatchObject({
      status: 400,
      duplicate: true,
    });

    expect(() => webhook.registerStrategy(null as never)).toThrow(/invalid analyst decision/);
    webhook.registerStrategy({
      type: 'analyst.decision.ping',
      handle: async (data) => ({ status: 200, body: { data: { tenantId: data.tenantId } } }),
    });
    const ping = delivery({ tenantId: 'tenant_1' }, { type: 'analyst.decision.ping' });
    expect(await webhook.handle(ping.payload, ping.signature)).toEqual({
      status: 200,
      body: { data: { tenantId: 'tenant_1' } },
    });

    expect(ANALYST_DECISION_SIGNATURE_HEADER).toBe('x-analyst-decision-signature');
    expect(
      verifyAnalystDecisionSignature(valid.signature, valid.payload, [SECRET], Math.floor(NOW / 1000)),
    ).toEqual({ ok: true, timestamp: Math.floor(NOW / 1000) });
    expect(events.snapshot()['analyst_decision_log.signature_rejected.mismatch']).toBe(1);
    expect(events.snapshot()['analyst_decision_log.signature_rejected.stale']).toBe(1);
    expect(events.snapshot()['analyst_decision_log.webhook_refused.UNKNOWN_EVENT_TYPE']).toBe(1);
  });

  it('isolates event sink failures, bounds remembered events and serialises concurrent appends', async () => {
    const throwing = new AnalystDecisionWebhook({
      secrets: [SECRET],
      routes: ROUTES,
      now: () => NOW,
      events: {
        emit: () => {
          throw new Error('sink down');
        },
        snapshot: () => ({}),
      },
    });
    const ok = delivery(decisionData());
    expect((await throwing.handle(ok.payload, ok.signature)).status).toBe(200);

    const lines: string[] = [];
    const boundedEvents = createAnalystDecisionLogEvents((line) => {
      lines.push(line);
    });
    const bounded = new AnalystDecisionWebhook({
      secrets: [SECRET],
      routes: ROUTES,
      now: () => NOW,
      events: boundedEvents,
      maxRememberedEvents: 1,
    });
    const first = delivery(decisionData(), { id: 'evt_first' });
    const second = delivery(decisionData({
      decision: decision({ decisionId: 'dec_2', at: 110 }),
    }), { id: 'evt_second' });
    expect((await bounded.handle(first.payload, first.signature)).status).toBe(200);
    expect((await bounded.handle(second.payload, second.signature)).status).toBe(200);
    // The first event id was evicted, but the decision id still deduplicates.
    const replay = await bounded.handle(first.payload, first.signature);
    expect(replay).toMatchObject({ status: 200, duplicate: true });
    expect(bounded.entriesFor('tenant_1', 'us_west')).toHaveLength(2);

    const writes: string[] = [];
    const failingWriteEvents = createAnalystDecisionLogEvents(() => {
      throw new Error('stdout closed');
    });
    expect(() => failingWriteEvents.emit({ name: 'analyst_decision_log.webhook_applied' })).not.toThrow();
    expect(failingWriteEvents.snapshot()).toEqual({ 'analyst_decision_log.webhook_applied': 1 });

    const concurrentWebhook = new AnalystDecisionWebhook({
      secrets: [SECRET],
      routes: ROUTES,
      now: () => NOW,
      events: createAnalystDecisionLogEvents((line) => writes.push(line)),
    });
    const concurrent = [
      delivery(decisionData({ decision: decision({ decisionId: 'dec_c1', at: 100 }) })),
      delivery(decisionData({ decision: decision({ decisionId: 'dec_c2', at: 100 }) })),
    ];
    const results = await Promise.all(
      concurrent.map((body) => concurrentWebhook.handle(body.payload, body.signature)),
    );
    expect(results.map((result) => result.status)).toEqual([200, 200]);
    const chain = concurrentWebhook.entriesFor('tenant_1', 'us_west');
    expect(chain).toHaveLength(2);
    expect(new Set(chain.map((entry) => entry.decisionId))).toEqual(new Set(['dec_c1', 'dec_c2']));
    expect(await verifyAnalystDecisionLog(chain)).toEqual({ valid: true, checked: 2 });

    const duplicateDecisionBodies = [
      delivery(decisionData({ decision: decision({ decisionId: 'dec_same', at: 100 }) }), { id: 'evt_dup_a' }),
      delivery(decisionData({ decision: decision({ decisionId: 'dec_same', at: 100 }) }), { id: 'evt_dup_b' }),
    ];
    const duplicateResults = await Promise.all(
      duplicateDecisionBodies.map((body) => concurrentWebhook.handle(body.payload, body.signature)),
    );
    expect(duplicateResults.map((result) => result.status)).toEqual([200, 200]);
    const flags = duplicateResults.map((result) => dataOf(result).duplicate === true);
    expect(flags.filter(Boolean)).toHaveLength(1);
    expect(concurrentWebhook.entriesFor('tenant_1', 'us_west')).toHaveLength(3);
  });
});
