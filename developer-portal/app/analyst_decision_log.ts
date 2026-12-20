/**
 * Analyst decision log endpoints with jurisdictional routing (#1755).
 *
 *   record   { tenantId, jurisdiction, decision }  admin + step-up, Idempotency-Key
 *   resolve  { tenantId, jurisdiction }            operator session
 *   get      { tenantId, jurisdiction }            operator session
 *
 * Recording an analyst approve/reject/hold/release changes what a payout batch
 * executes, so it requires the same fresh WebAuthn step-up as the rest of the
 * admin area and an `Idempotency-Key` header. `decision` is validated with
 * `contracts/receipt_chain/analyst_decision_log` and appended to the
 * hash-chained log for the route that owns the jurisdiction:
 *
 * - Routes come from `ANALYST_DECISION_ROUTES` as
 *   `jurisdiction:routeId:queue,...` (e.g. `US-CA:us_west:us-west-queue,US:us:us-queue,*:default:global-queue`).
 *   Resolution picks an exact region, then the country, then the wildcard.
 *   No match fails closed with `JURISDICTION_UNROUTED`.
 * - Each `(tenantId, routeId)` keeps its own chain, so regional queues are
 *   independently verifiable. Decision ids are unique per tenant; replaying
 *   the same decision returns it with `duplicate: true`, while different
 *   content or a different route at the same id is `DECISION_CONFLICT`.
 * - Entries in a chain must have nondecreasing `at`; an older decision is
 *   refused with `DECISION_OUT_OF_ORDER` and the chain's last timestamp.
 * - Tenants come from `ANALYST_DECISION_TENANTS`; with nothing configured every
 *   tenant is unknown and the portal fails closed.
 *
 * The record request is idempotent: the same key and body replay the first
 * response (a concurrent duplicate waits for it); the same key with a
 * different body is `IDEMPOTENCY_KEY_REUSED`. Events are logged as
 * `analyst_decision_log.*` JSON lines with ids, route metadata and machine
 * reason codes; the analyst's free-text rationale is never logged.
 */
import { jsonResponse, requestCorrelation, requireAdminApi, requireOperator, type AdminGuardDeps } from '@/app/admin/guard';
import { getPortalRuntime } from '@/app/admin/runtime';
import type { SecurityEventContext } from '@/lib/webauthn';
import {
  AnalystDecisionLogError,
  appendAnalystDecision,
  validateAnalystDecisionInput,
  verifyAnalystDecisionLog,
  type AnalystDecisionInput,
  type AnalystDecisionLogEntry,
  type AnalystDecisionLogVerification,
} from '../../contracts/receipt_chain/analyst_decision_log';

export const MAX_ANALYST_DECISION_RECORD_REQUEST_BYTES = 8 * 1024;
export const MAX_ANALYST_DECISION_QUERY_REQUEST_BYTES = 1024;
export const ANALYST_DECISION_PORTAL_IDEMPOTENCY_TTL_MS = 24 * 60 * 60 * 1000;

const IDEMPOTENCY_KEY = /^[A-Za-z0-9_-]{16,128}$/;
const TENANT = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
const ROUTE_ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;
const JURISDICTION_INPUT = /^[A-Z]{2}(?:-[A-Z0-9]{1,3})?$/;
const JURISDICTION_CONFIG = /^(?:\*|[A-Z]{2}(?:-[A-Z0-9]{1,3})?)$/;
const MAX_CONCURRENT_APPEND_RETRIES = 3;

export type AnalystDecisionPortalErrorCode =
  | 'INVALID_TENANT'
  | 'UNKNOWN_TENANT'
  | 'INVALID_ROUTE'
  | 'INVALID_JURISDICTION'
  | 'JURISDICTION_UNROUTED'
  | 'INVALID_DECISION'
  | 'DECISION_CONFLICT'
  | 'DECISION_OUT_OF_ORDER'
  | 'CONFLICT';

export const ANALYST_DECISION_PORTAL_HTTP_STATUS: Record<AnalystDecisionPortalErrorCode, number> = {
  INVALID_TENANT: 422,
  UNKNOWN_TENANT: 404,
  INVALID_ROUTE: 500,
  INVALID_JURISDICTION: 422,
  JURISDICTION_UNROUTED: 422,
  INVALID_DECISION: 422,
  DECISION_CONFLICT: 409,
  DECISION_OUT_OF_ORDER: 409,
  CONFLICT: 409,
};

export class AnalystDecisionPortalError extends Error {
  readonly code: AnalystDecisionPortalErrorCode;
  readonly details: Readonly<Record<string, unknown>>;

  constructor(
    code: AnalystDecisionPortalErrorCode,
    message: string,
    details: Record<string, unknown> = {},
  ) {
    super(message);
    this.name = 'AnalystDecisionPortalError';
    this.code = code;
    this.details = Object.freeze({ ...details });
  }
}

export type AnalystDecisionPortalEventName =
  | 'analyst_decision_log.recorded'
  | 'analyst_decision_log.record_replayed'
  | 'analyst_decision_log.record_rejected'
  | 'analyst_decision_log.route_resolved'
  | 'analyst_decision_log.route_rejected'
  | 'analyst_decision_log.log_viewed'
  | 'analyst_decision_log.log_invalid';

export interface AnalystDecisionPortalEvents {
  emit(event: { name: AnalystDecisionPortalEventName; reason?: string; [key: string]: unknown }): void;
  snapshot(): Readonly<Record<string, number>>;
}

/** Structured JSON-line logger plus counters keyed by event name and reason. */
export function createAnalystDecisionPortalEvents(
  write: (line: string) => void = (line) => console.info(line),
): AnalystDecisionPortalEvents {
  const counters = new Map<string, number>();
  return {
    emit(event) {
      const key = event.reason ? `${event.name}.${event.reason}` : event.name;
      counters.set(key, (counters.get(key) ?? 0) + 1);
      try {
        const { name, ...fields } = event;
        write(JSON.stringify({ service: 'analyst-decision-log', event: name, ...fields }));
      } catch {
        // Observability must never break portal requests.
      }
    },
    snapshot: () => Object.fromEntries(counters),
  };
}

export interface AnalystDecisionRoute {
  readonly jurisdiction: string;
  readonly routeId: string;
  readonly queue: string;
}

export interface ResolvedAnalystDecisionRoute {
  readonly jurisdiction: string;
  readonly routeId: string;
  readonly queue: string;
  readonly matched: 'region' | 'country' | 'default';
}

export interface PublicAnalystDecisionRoute {
  readonly routeId: string;
  readonly queue: string;
  readonly matched: 'region' | 'country' | 'default';
}

export function normalizeAnalystDecisionJurisdiction(raw: unknown): string {
  if (typeof raw !== 'string') {
    throw new AnalystDecisionPortalError('INVALID_JURISDICTION', 'jurisdiction must be a country or country-region code');
  }
  const normalized = raw.trim().toUpperCase();
  if (!JURISDICTION_INPUT.test(normalized)) {
    throw new AnalystDecisionPortalError('INVALID_JURISDICTION', 'jurisdiction must be a country or country-region code');
  }
  return normalized;
}

export function validateAnalystDecisionRoutes(
  routes: readonly AnalystDecisionRoute[],
): readonly AnalystDecisionRoute[] {
  if (!Array.isArray(routes)) {
    throw new AnalystDecisionPortalError('INVALID_ROUTE', 'routes must be an array');
  }
  const seen = new Set<string>();
  const validated: AnalystDecisionRoute[] = [];
  for (const route of routes) {
    if (typeof route !== 'object' || route === null || Array.isArray(route)) {
      throw new AnalystDecisionPortalError('INVALID_ROUTE', 'route must be an object');
    }
    if (typeof route.jurisdiction !== 'string') {
      throw new AnalystDecisionPortalError('INVALID_ROUTE', 'route jurisdiction must be a string');
    }
    const jurisdiction = route.jurisdiction.trim().toUpperCase();
    if (!JURISDICTION_CONFIG.test(jurisdiction)) {
      throw new AnalystDecisionPortalError(
        'INVALID_ROUTE',
        `route jurisdiction "${route.jurisdiction.slice(0, 32)}" is invalid`,
      );
    }
    if (typeof route.routeId !== 'string' || !ROUTE_ID.test(route.routeId)) {
      throw new AnalystDecisionPortalError('INVALID_ROUTE', 'route routeId is invalid');
    }
    if (typeof route.queue !== 'string' || !ROUTE_ID.test(route.queue)) {
      throw new AnalystDecisionPortalError('INVALID_ROUTE', 'route queue is invalid');
    }
    if (seen.has(jurisdiction)) {
      throw new AnalystDecisionPortalError('INVALID_ROUTE', `route jurisdiction ${jurisdiction} is defined twice`);
    }
    seen.add(jurisdiction);
    validated.push(Object.freeze({ jurisdiction, routeId: route.routeId, queue: route.queue }));
  }
  return Object.freeze(validated);
}

/** Parse `US-CA:us_west:us-west-queue,US:us:us-queue,*:default:global-queue`. */
export function parseAnalystDecisionRoutes(raw: string | undefined): readonly AnalystDecisionRoute[] {
  const routes: AnalystDecisionRoute[] = [];
  for (const entry of (raw ?? '').split(',')) {
    const trimmed = entry.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(':');
    if (parts.length !== 3 || parts.some((part) => part.trim().length === 0)) {
      throw new AnalystDecisionPortalError('INVALID_ROUTE', 'each route must be jurisdiction:routeId:queue');
    }
    routes.push({
      jurisdiction: parts[0].trim(),
      routeId: parts[1].trim(),
      queue: parts[2].trim(),
    });
  }
  return validateAnalystDecisionRoutes(routes);
}

/** Resolve exact region, then country, then wildcard; refuse when nothing matches. */
export function resolveAnalystDecisionRoute(
  routes: readonly AnalystDecisionRoute[],
  rawJurisdiction: unknown,
): ResolvedAnalystDecisionRoute {
  const jurisdiction = normalizeAnalystDecisionJurisdiction(rawJurisdiction);
  const exact = routes.find((route) => route.jurisdiction === jurisdiction);
  if (exact) {
    return Object.freeze({
      jurisdiction,
      routeId: exact.routeId,
      queue: exact.queue,
      matched: jurisdiction.includes('-') ? 'region' : 'country',
    });
  }
  const country = jurisdiction.split('-')[0];
  if (country !== jurisdiction) {
    const countryRoute = routes.find((route) => route.jurisdiction === country);
    if (countryRoute) {
      return Object.freeze({
        jurisdiction,
        routeId: countryRoute.routeId,
        queue: countryRoute.queue,
        matched: 'country',
      });
    }
  }
  const fallback = routes.find((route) => route.jurisdiction === '*');
  if (fallback) {
    return Object.freeze({
      jurisdiction,
      routeId: fallback.routeId,
      queue: fallback.queue,
      matched: 'default',
    });
  }
  throw new AnalystDecisionPortalError(
    'JURISDICTION_UNROUTED',
    `no analyst decision route is configured for ${jurisdiction}`,
    { jurisdiction },
  );
}

export function readAnalystDecisionTenants(value: string | undefined): Set<string> {
  const tenants = new Set<string>();
  for (const raw of (value ?? '').split(',')) {
    const tenant = raw.trim();
    if (!tenant) continue;
    if (!TENANT.test(tenant)) {
      throw new AnalystDecisionPortalError('INVALID_TENANT', `tenant "${tenant.slice(0, 64)}" is invalid`);
    }
    tenants.add(tenant);
  }
  return tenants;
}

interface StoredResponse {
  status: number;
  body: unknown;
}

interface RecordRequest {
  bodyDigest: string;
  expiresAt: number;
  response: Promise<StoredResponse>;
}

interface StoredPortalDecision {
  readonly tenantId: string;
  readonly route: ResolvedAnalystDecisionRoute;
  readonly entry: AnalystDecisionLogEntry;
}

export interface AnalystDecisionPortalState {
  tenants: ReadonlySet<string>;
  routes: readonly AnalystDecisionRoute[];
  logs: Map<string, AnalystDecisionLogEntry[]>;
  decisions: Map<string, StoredPortalDecision>;
  events: AnalystDecisionPortalEvents;
  recordRequests: Map<string, RecordRequest>;
}

export type AnalystDecisionPortalDeps = AdminGuardDeps & { analystDecisions: AnalystDecisionPortalState };

export function createAnalystDecisionState(
  env: Record<string, string | undefined> = process.env,
  overrides: Partial<Pick<AnalystDecisionPortalState, 'events'>> = {},
): AnalystDecisionPortalState {
  return {
    tenants: readAnalystDecisionTenants(env.ANALYST_DECISION_TENANTS),
    routes: parseAnalystDecisionRoutes(env.ANALYST_DECISION_ROUTES),
    logs: new Map(),
    decisions: new Map(),
    events: overrides.events ?? createAnalystDecisionPortalEvents(),
    recordRequests: new Map(),
  };
}

let cached: AnalystDecisionPortalState | null = null;

/** Process-wide state, like the portal's step-up sessions. */
export function getAnalystDecisionDeps(): AnalystDecisionPortalDeps {
  cached ??= createAnalystDecisionState();
  return { ...getPortalRuntime(), analystDecisions: cached };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function emit(state: AnalystDecisionPortalState, event: Parameters<AnalystDecisionPortalEvents['emit']>[0]): void {
  try {
    state.events.emit(event);
  } catch {
    // Observability must never break portal requests.
  }
}

async function readJson(
  request: Request,
  maxBytes: number,
): Promise<{ value: Record<string, unknown>; text: string } | 'too-large' | null> {
  const declared = Number(request.headers.get('content-length'));
  if (Number.isFinite(declared) && declared > maxBytes) return 'too-large';
  let text: string;
  try {
    text = await request.text();
  } catch {
    return null;
  }
  if (new TextEncoder().encode(text).byteLength > maxBytes) return 'too-large';
  try {
    const value: unknown = JSON.parse(text);
    return isRecord(value) ? { value, text } : null;
  } catch {
    return null;
  }
}

function invalidBody(body: 'too-large' | null): Response {
  return body === 'too-large'
    ? jsonResponse(413, { error: 'BODY_TOO_LARGE', message: 'Request body is too large' })
    : jsonResponse(400, { error: 'INVALID_INPUT', message: 'Expected a JSON object' });
}

function errorStored(error: unknown): StoredResponse {
  if (error instanceof AnalystDecisionPortalError) {
    return {
      status: ANALYST_DECISION_PORTAL_HTTP_STATUS[error.code],
      body: { error: error.code, message: error.message, ...error.details },
    };
  }
  if (error instanceof AnalystDecisionLogError) {
    return { status: 422, body: { error: 'INVALID_DECISION', message: error.message } };
  }
  return { status: 500, body: { error: 'INTERNAL_ERROR', message: 'Analyst decision log request failed' } };
}

function knownTenant(state: AnalystDecisionPortalState, tenantId: unknown): string {
  if (typeof tenantId !== 'string' || !TENANT.test(tenantId)) {
    throw new AnalystDecisionPortalError('INVALID_TENANT', 'tenantId is invalid');
  }
  if (!state.tenants.has(tenantId)) {
    throw new AnalystDecisionPortalError('UNKNOWN_TENANT', 'unknown tenant');
  }
  return tenantId;
}

function publicRoute(route: ResolvedAnalystDecisionRoute): PublicAnalystDecisionRoute {
  return Object.freeze({ routeId: route.routeId, queue: route.queue, matched: route.matched });
}

function sameDecision(entry: AnalystDecisionLogEntry, input: AnalystDecisionInput): boolean {
  return (
    entry.decisionId === input.decisionId &&
    entry.batchId === input.batchId &&
    entry.itemId === input.itemId &&
    entry.analystId === input.analystId &&
    entry.decision === input.decision &&
    entry.reason === input.reason &&
    entry.at === input.at
  );
}

function chainKey(tenantId: string, routeId: string): string {
  return `${tenantId}:${routeId}`;
}

function decisionKey(tenantId: string, decisionId: string): string {
  return `${tenantId}:${decisionId}`;
}

async function sha256Hex(value: string): Promise<string> {
  const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(value));
  return Array.from(new Uint8Array(bytes), (byte) => byte.toString(16).padStart(2, '0')).join('');
}

function pruneRequests(state: AnalystDecisionPortalState, now: number): void {
  for (const [key, record] of state.recordRequests) {
    if (record.expiresAt <= now) state.recordRequests.delete(key);
  }
}

function decisionRequestDigestSource(body: Record<string, unknown>): unknown[] {
  const decision = isRecord(body.decision) ? body.decision : null;
  return [
    body.tenantId ?? null,
    body.jurisdiction ?? null,
    decision
      ? [
          decision.decisionId ?? null,
          decision.batchId ?? null,
          decision.itemId ?? null,
          decision.analystId ?? null,
          decision.decision ?? null,
          typeof decision.reason === 'string' ? decision.reason.trim() : decision.reason ?? null,
          decision.at ?? null,
        ]
      : null,
  ];
}

function duplicateResponse(
  state: AnalystDecisionPortalState,
  existing: StoredPortalDecision,
  tenantId: string,
  jurisdiction: string,
): StoredResponse {
  const entries = state.logs.get(chainKey(tenantId, existing.route.routeId)) ?? [];
  return {
    status: 200,
    body: {
      data: {
        tenantId,
        jurisdiction,
        route: publicRoute(existing.route),
        entry: existing.entry,
        duplicate: true,
        chain: {
          entries: entries.length,
          headDigest: entries[entries.length - 1]?.digest ?? existing.entry.digest,
        },
      },
    },
  };
}

async function recordDecision(
  state: AnalystDecisionPortalState,
  body: Record<string, unknown>,
  operatorId: string,
  correlation: SecurityEventContext,
): Promise<StoredResponse> {
  try {
    const tenantId = knownTenant(state, body.tenantId);
    const jurisdiction = normalizeAnalystDecisionJurisdiction(body.jurisdiction);
    const route = resolveAnalystDecisionRoute(state.routes, jurisdiction);

    let decision: AnalystDecisionInput;
    try {
      decision = validateAnalystDecisionInput(body.decision);
    } catch (error) {
      if (error instanceof AnalystDecisionLogError) {
        throw new AnalystDecisionPortalError('INVALID_DECISION', error.message);
      }
      throw error;
    }

    const key = decisionKey(tenantId, decision.decisionId);
    const existing = state.decisions.get(key);
    if (existing) {
      if (existing.route.routeId !== route.routeId || !sameDecision(existing.entry, decision)) {
        throw new AnalystDecisionPortalError('DECISION_CONFLICT', 'decision id is already recorded with different content', {
          decisionId: decision.decisionId,
          routeId: existing.route.routeId,
        });
      }
      return duplicateResponse(state, existing, tenantId, jurisdiction);
    }

    for (let attempt = 0; attempt < MAX_CONCURRENT_APPEND_RETRIES; attempt += 1) {
      const bucketKey = chainKey(tenantId, route.routeId);
      const entries = state.logs.get(bucketKey) ?? [];
      const last = entries[entries.length - 1];
      if (last && decision.at < last.at) {
        throw new AnalystDecisionPortalError('DECISION_OUT_OF_ORDER', 'decision time must not go backwards', {
          lastAt: last.at,
          at: decision.at,
        });
      }

      let entry: AnalystDecisionLogEntry;
      try {
        entry = await appendAnalystDecision(entries, decision);
      } catch (error) {
        if (error instanceof AnalystDecisionLogError) {
          throw new AnalystDecisionPortalError('INVALID_DECISION', error.message);
        }
        throw error;
      }

      // Re-check after the async digest: a concurrent request may have recorded the same id or advanced the chain.
      const raced = state.decisions.get(key);
      if (raced) {
        if (raced.route.routeId !== route.routeId || !sameDecision(raced.entry, decision)) {
          throw new AnalystDecisionPortalError('DECISION_CONFLICT', 'decision id is already recorded with different content', {
            decisionId: decision.decisionId,
            routeId: raced.route.routeId,
          });
        }
        return duplicateResponse(state, raced, tenantId, jurisdiction);
      }
      const latest = state.logs.get(bucketKey) ?? [];
      if (latest.length !== entries.length) continue;
      const nextEntries = [...entries, entry];
      state.logs.set(bucketKey, nextEntries);
      state.decisions.set(key, { tenantId, route, entry });
      emit(state, {
        name: 'analyst_decision_log.recorded',
        tenantId,
        jurisdiction,
        routeId: route.routeId,
        queue: route.queue,
        matched: route.matched,
        decisionId: entry.decisionId,
        batchId: entry.batchId,
        itemId: entry.itemId,
        decisionKind: entry.decision,
        seq: entry.seq,
        operatorId,
        ...correlation,
      });
      return {
        status: 200,
        body: {
          data: {
            tenantId,
            jurisdiction,
            route: publicRoute(route),
            entry,
            chain: { entries: nextEntries.length, headDigest: entry.digest },
          },
        },
      };
    }
    throw new AnalystDecisionPortalError('CONFLICT', 'analyst decision log changed concurrently; retry');
  } catch (error) {
    const response = errorStored(error);
    emit(state, {
      name: 'analyst_decision_log.record_rejected',
      operatorId,
      reason: error instanceof AnalystDecisionPortalError ? error.code : error instanceof AnalystDecisionLogError ? 'INVALID_DECISION' : 'INTERNAL_ERROR',
      ...correlation,
    });
    return response;
  }
}

export async function handleRecordAnalystDecision(
  request: Request,
  deps: AnalystDecisionPortalDeps,
): Promise<Response> {
  const gate = await requireAdminApi(request, deps);
  if (!gate.ok) return gate.response;
  const correlation = requestCorrelation(request.headers);

  const key = request.headers.get('idempotency-key');
  if (!key || !IDEMPOTENCY_KEY.test(key)) {
    return jsonResponse(400, {
      error: 'IDEMPOTENCY_KEY_REQUIRED',
      message: 'Idempotency-Key header must be 16-128 characters of A-Z, a-z, 0-9, _ or -',
    });
  }
  const body = await readJson(request, MAX_ANALYST_DECISION_RECORD_REQUEST_BYTES);
  if (body === 'too-large' || body === null) return invalidBody(body);

  const now = (deps.clock ?? { now: () => Date.now() }).now();
  const state = deps.analystDecisions;
  pruneRequests(state, now);
  const scopedKey = `${gate.operatorId}:${key}`;
  const bodyDigest = await sha256Hex(JSON.stringify(decisionRequestDigestSource(body.value)));
  const existing = state.recordRequests.get(scopedKey);
  if (existing) {
    if (existing.bodyDigest !== bodyDigest) {
      emit(state, {
        name: 'analyst_decision_log.record_rejected',
        operatorId: gate.operatorId,
        reason: 'IDEMPOTENCY_KEY_REUSED',
        ...correlation,
      });
      return jsonResponse(409, {
        error: 'IDEMPOTENCY_KEY_REUSED',
        message: 'Idempotency-Key was already used for a different analyst decision',
      });
    }
    const replay = await existing.response;
    emit(state, {
      name: 'analyst_decision_log.record_replayed',
      operatorId: gate.operatorId,
      ...correlation,
    });
    const response = jsonResponse(replay.status, replay.body);
    response.headers.set('idempotent-replayed', 'true');
    return response;
  }

  const pending = recordDecision(state, body.value, gate.operatorId, correlation);
  state.recordRequests.set(scopedKey, {
    bodyDigest,
    expiresAt: now + ANALYST_DECISION_PORTAL_IDEMPOTENCY_TTL_MS,
    response: pending,
  });
  const result = await pending;
  // Internal errors are not replayable, so the caller can retry with the same key.
  if (result.status >= 500) state.recordRequests.delete(scopedKey);
  return jsonResponse(result.status, result.body);
}

export async function handleResolveAnalystRoute(
  request: Request,
  deps: AnalystDecisionPortalDeps,
): Promise<Response> {
  const gate = await requireOperator(request, deps);
  if (!gate.ok) return gate.response;
  const correlation = requestCorrelation(request.headers);
  const body = await readJson(request, MAX_ANALYST_DECISION_QUERY_REQUEST_BYTES);
  if (body === 'too-large' || body === null) return invalidBody(body);

  const state = deps.analystDecisions;
  try {
    const tenantId = knownTenant(state, body.value.tenantId);
    const jurisdiction = normalizeAnalystDecisionJurisdiction(body.value.jurisdiction);
    const route = resolveAnalystDecisionRoute(state.routes, jurisdiction);
    emit(state, {
      name: 'analyst_decision_log.route_resolved',
      tenantId,
      jurisdiction,
      routeId: route.routeId,
      queue: route.queue,
      matched: route.matched,
      operatorId: gate.operatorId,
      ...correlation,
    });
    return jsonResponse(200, {
      data: { tenantId, jurisdiction, route: publicRoute(route) },
    });
  } catch (error) {
    emit(state, {
      name: 'analyst_decision_log.route_rejected',
      operatorId: gate.operatorId,
      reason:
        error instanceof AnalystDecisionPortalError
          ? error.code
          : error instanceof AnalystDecisionLogError
            ? 'INVALID_DECISION'
            : 'INTERNAL_ERROR',
      ...correlation,
    });
    const stored = errorStored(error);
    return jsonResponse(stored.status, stored.body);
  }
}

export async function handleGetAnalystDecisionLog(
  request: Request,
  deps: AnalystDecisionPortalDeps,
): Promise<Response> {
  const gate = await requireOperator(request, deps);
  if (!gate.ok) return gate.response;
  const correlation = requestCorrelation(request.headers);
  const body = await readJson(request, MAX_ANALYST_DECISION_QUERY_REQUEST_BYTES);
  if (body === 'too-large' || body === null) return invalidBody(body);

  const state = deps.analystDecisions;
  try {
    const tenantId = knownTenant(state, body.value.tenantId);
    const jurisdiction = normalizeAnalystDecisionJurisdiction(body.value.jurisdiction);
    const route = resolveAnalystDecisionRoute(state.routes, jurisdiction);
    const entries = state.logs.get(chainKey(tenantId, route.routeId)) ?? [];
    const verification: AnalystDecisionLogVerification = await verifyAnalystDecisionLog(entries);
    const chain = {
      entries: entries.length,
      headDigest: entries[entries.length - 1]?.digest ?? null,
      valid: verification.valid,
      checked: verification.checked,
      ...(verification.brokenAt !== undefined ? { brokenAt: verification.brokenAt } : {}),
      ...(verification.reason !== undefined ? { reason: verification.reason } : {}),
    };
    emit(state, {
      name: verification.valid ? 'analyst_decision_log.log_viewed' : 'analyst_decision_log.log_invalid',
      tenantId,
      jurisdiction,
      routeId: route.routeId,
      queue: route.queue,
      matched: route.matched,
      entries: entries.length,
      operatorId: gate.operatorId,
      ...(verification.valid ? {} : { reason: verification.reason ?? 'invalid' }),
      ...correlation,
    });
    return jsonResponse(200, {
      data: {
        tenantId,
        jurisdiction,
        route: publicRoute(route),
        entries,
        chain,
      },
    });
  } catch (error) {
    emit(state, {
      name: 'analyst_decision_log.route_rejected',
      operatorId: gate.operatorId,
      reason: error instanceof AnalystDecisionPortalError ? error.code : 'INTERNAL_ERROR',
      ...correlation,
    });
    const stored = errorStored(error);
    return jsonResponse(stored.status, stored.body);
  }
}
