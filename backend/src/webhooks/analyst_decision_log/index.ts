/**
 * Signed analyst decision log webhook with jurisdictional routing (#1755).
 *
 * Analysts approve, reject, hold or release payout items through an upstream
 * console that posts signed events here. Each event names a tenant, a
 * jurisdiction and one decision:
 *
 *   POST { id, type: "analyst.decision.recorded", data: { tenantId, jurisdiction, decision } }
 *   x-analyst-decision-signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>
 *
 * Decisions are validated with `contracts/receipt_chain/analyst_decision_log`
 * and appended to the hash-chained log for the route that owns the
 * jurisdiction. `resolveAnalystDecisionRoute` picks the most specific route:
 * exact region (`US-CA`), then country (`US`), then wildcard (`*`). A
 * jurisdiction with no matching route is refused (`JURISDICTION_UNROUTED`)
 * instead of silently landing in a default queue.
 *
 * The log is scoped by `(tenantId, routeId)` so each jurisdictional queue has
 * its own tamper-evident chain; a batch whose items span regions is split
 * across the responsible queues. Decision ids are unique per tenant: replaying
 * the same decision returns the original entry with `duplicate: true`, while
 * reusing an id with different content or a different route is a
 * `DECISION_CONFLICT`. Entries in one chain must have nondecreasing `at`, so a
 * late-arriving older decision gets `DECISION_OUT_OF_ORDER` with the chain's
 * last timestamp.
 *
 * Event ids are processed once; retries return the original response marked
 * `duplicate: true`. Refusals are remembered so a replayed event cannot change
 * outcome, except internal errors (500) which stay retryable. Events are logged
 * as `analyst_decision_log.*` JSON lines with ids, route metadata and machine
 * reason codes; the analyst's free-text rationale is never logged.
 */
import { createHmac, timingSafeEqual } from 'node:crypto';
import {
  AnalystDecisionLogError,
  appendAnalystDecision,
  validateAnalystDecisionInput,
  type AnalystDecisionInput,
  type AnalystDecisionLogEntry,
} from '../../../../contracts/receipt_chain/analyst_decision_log.js';

export const ANALYST_DECISION_SIGNATURE_HEADER = 'x-analyst-decision-signature';
export const ANALYST_DECISION_SIGNATURE_TOLERANCE_SECONDS = 300;
export const MIN_ANALYST_DECISION_SECRET_LENGTH = 32;
export const MAX_ANALYST_DECISION_BODY_BYTES = 16 * 1024;
export const ANALYST_DECISION_RECORDED_EVENT = 'analyst.decision.recorded';

const EVENT_ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const RECORD_ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;
const HEX64 = /^[0-9a-f]{64}$/;
const JURISDICTION_INPUT = /^[A-Z]{2}(?:-[A-Z0-9]{1,3})?$/;
const JURISDICTION_CONFIG = /^(?:\*|[A-Z]{2}(?:-[A-Z0-9]{1,3})?)$/;
const MAX_CONCURRENT_APPEND_RETRIES = 3;

export type AnalystDecisionLogEventName =
  | 'analyst_decision_log.signature_rejected'
  | 'analyst_decision_log.webhook_applied'
  | 'analyst_decision_log.webhook_duplicate'
  | 'analyst_decision_log.webhook_refused'
  | 'analyst_decision_log.route_rejected';

export interface AnalystDecisionLogEvent {
  readonly name: AnalystDecisionLogEventName;
  [key: string]: unknown;
}

export interface AnalystDecisionLogEvents {
  emit(event: AnalystDecisionLogEvent): void;
  snapshot(): Readonly<Record<string, number>>;
}

/** Structured JSON-line logger plus counters keyed by event name and reason. */
export function createAnalystDecisionLogEvents(
  write: (line: string) => void = (line) => console.info(line),
): AnalystDecisionLogEvents {
  const counters = new Map<string, number>();
  return {
    emit(event) {
      const key = event.reason ? `${event.name}.${String(event.reason)}` : event.name;
      counters.set(key, (counters.get(key) ?? 0) + 1);
      try {
        const { name, ...fields } = event;
        write(JSON.stringify({ service: 'analyst-decision-log', event: name, ...fields }));
      } catch {
        // Observability must never break decision ingestion.
      }
    },
    snapshot: () => Object.fromEntries(counters),
  };
}

export type AnalystDecisionRoutingErrorCode =
  | 'INVALID_ROUTE'
  | 'INVALID_JURISDICTION'
  | 'JURISDICTION_UNROUTED';

export class AnalystDecisionRoutingError extends Error {
  readonly code: AnalystDecisionRoutingErrorCode;
  readonly details: Readonly<Record<string, unknown>>;

  constructor(code: AnalystDecisionRoutingErrorCode, message: string, details: Record<string, unknown> = {}) {
    super(message);
    this.name = 'AnalystDecisionRoutingError';
    this.code = code;
    this.details = Object.freeze({ ...details });
  }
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
    throw new AnalystDecisionRoutingError('INVALID_JURISDICTION', 'jurisdiction must be a country or country-region code');
  }
  const normalized = raw.trim().toUpperCase();
  if (!JURISDICTION_INPUT.test(normalized)) {
    throw new AnalystDecisionRoutingError('INVALID_JURISDICTION', 'jurisdiction must be a country or country-region code');
  }
  return normalized;
}

/** Validate and freeze route definitions; jurisdictions must be unique after normalisation. */
export function validateAnalystDecisionRoutes(routes: readonly AnalystDecisionRoute[]): readonly AnalystDecisionRoute[] {
  if (!Array.isArray(routes)) throw new AnalystDecisionRoutingError('INVALID_ROUTE', 'routes must be an array');
  const seen = new Set<string>();
  const validated: AnalystDecisionRoute[] = [];
  for (const route of routes) {
    if (typeof route !== 'object' || route === null || Array.isArray(route)) {
      throw new AnalystDecisionRoutingError('INVALID_ROUTE', 'route must be an object');
    }
    if (typeof route.jurisdiction !== 'string') {
      throw new AnalystDecisionRoutingError('INVALID_ROUTE', 'route jurisdiction must be a string');
    }
    const jurisdiction = route.jurisdiction.trim().toUpperCase();
    if (!JURISDICTION_CONFIG.test(jurisdiction)) {
      throw new AnalystDecisionRoutingError('INVALID_ROUTE', `route jurisdiction "${route.jurisdiction.slice(0, 32)}" is invalid`);
    }
    if (typeof route.routeId !== 'string' || !RECORD_ID.test(route.routeId)) {
      throw new AnalystDecisionRoutingError('INVALID_ROUTE', 'route routeId is invalid');
    }
    if (typeof route.queue !== 'string' || !RECORD_ID.test(route.queue)) {
      throw new AnalystDecisionRoutingError('INVALID_ROUTE', 'route queue is invalid');
    }
    if (seen.has(jurisdiction)) {
      throw new AnalystDecisionRoutingError('INVALID_ROUTE', `route jurisdiction ${jurisdiction} is defined twice`);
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
      throw new AnalystDecisionRoutingError(
        'INVALID_ROUTE',
        'each route must be jurisdiction:routeId:queue',
      );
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
  throw new AnalystDecisionRoutingError(
    'JURISDICTION_UNROUTED',
    `no analyst decision route is configured for ${jurisdiction}`,
    { jurisdiction },
  );
}

export function parseAnalystDecisionSecrets(raw: string | undefined): string[] {
  return (raw ?? '')
    .split(',')
    .map((secret) => secret.trim())
    .filter((secret) => secret.length >= MIN_ANALYST_DECISION_SECRET_LENGTH);
}

export function signAnalystDecisionPayload(secret: string, rawBody: string, timestampSeconds: number): string {
  const mac = createHmac('sha256', secret).update(`${timestampSeconds}.${rawBody}`).digest('hex');
  return `t=${timestampSeconds},v1=${mac}`;
}

export type AnalystDecisionSignatureResult =
  | { ok: true; timestamp: number }
  | { ok: false; reason: 'missing' | 'malformed' | 'stale' | 'mismatch' | 'unconfigured' };

export function verifyAnalystDecisionSignature(
  header: string | undefined,
  rawBody: string | undefined,
  secrets: readonly string[],
  nowSeconds: number,
  toleranceSeconds = ANALYST_DECISION_SIGNATURE_TOLERANCE_SECONDS,
): AnalystDecisionSignatureResult {
  if (secrets.length === 0) return { ok: false, reason: 'unconfigured' };
  if (!header || rawBody === undefined) return { ok: false, reason: 'missing' };
  if (header.length > 1024) return { ok: false, reason: 'malformed' };

  let timestamp: number | undefined;
  const candidates: Buffer[] = [];
  for (const part of header.split(',')) {
    const [key, value] = part.trim().split('=', 2);
    if (key === 't' && /^\d{1,12}$/.test(value ?? '')) timestamp = Number(value);
    else if (key === 'v1' && HEX64.test(value ?? '')) candidates.push(Buffer.from(value, 'hex'));
  }
  if (timestamp === undefined || candidates.length === 0 || candidates.length > 4) {
    return { ok: false, reason: 'malformed' };
  }
  if (Math.abs(nowSeconds - timestamp) > toleranceSeconds) return { ok: false, reason: 'stale' };

  for (const secret of secrets) {
    const expected = createHmac('sha256', secret).update(`${timestamp}.${rawBody}`).digest();
    if (candidates.some((candidate) => timingSafeEqual(candidate, expected))) return { ok: true, timestamp };
  }
  return { ok: false, reason: 'mismatch' };
}

export type AnalystDecisionWebhookStatus = 200 | 400 | 401 | 404 | 409 | 413 | 422 | 500 | 503;

export type AnalystDecisionWebhookResult = {
  status: AnalystDecisionWebhookStatus;
  duplicate?: boolean;
  body: Record<string, unknown>;
};

export interface AnalystDecisionWebhookEvent {
  id: string;
  type: string;
  data: Record<string, unknown>;
}

export interface AnalystDecisionWebhookStrategy {
  readonly type: string;
  handle(data: Record<string, unknown>): Promise<AnalystDecisionWebhookResult>;
}

export interface AnalystDecisionWebhookOptions {
  /** Secrets, newest first. Defaults to ANALYST_DECISION_WEBHOOK_SECRETS. */
  secrets?: readonly string[];
  /** Jurisdiction routes. Defaults to parsing ANALYST_DECISION_ROUTES. */
  routes?: readonly AnalystDecisionRoute[];
  events?: AnalystDecisionLogEvents;
  now?: () => number;
  toleranceSeconds?: number;
  maxRememberedEvents?: number;
}

interface StoredDecision {
  readonly tenantId: string;
  readonly route: ResolvedAnalystDecisionRoute;
  readonly entry: AnalystDecisionLogEntry;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function failed(
  status: AnalystDecisionWebhookStatus,
  code: string,
  details: Record<string, unknown> = {},
): AnalystDecisionWebhookResult {
  return { status, body: { error: { code, ...details } } };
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

export class AnalystDecisionWebhook {
  private readonly secrets: readonly string[];
  private readonly routes: readonly AnalystDecisionRoute[];
  private readonly events: AnalystDecisionLogEvents;
  private readonly now: () => number;
  private readonly toleranceSeconds: number;
  private readonly maxRememberedEvents: number;
  private readonly strategies = new Map<string, AnalystDecisionWebhookStrategy>();
  private readonly seen = new Map<string, { status: AnalystDecisionWebhookStatus; body: Record<string, unknown> }>();
  private readonly logs = new Map<string, AnalystDecisionLogEntry[]>();
  private readonly decisions = new Map<string, StoredDecision>();

  constructor(options: AnalystDecisionWebhookOptions = {}) {
    this.secrets = options.secrets ?? parseAnalystDecisionSecrets(process.env.ANALYST_DECISION_WEBHOOK_SECRETS);
    this.routes = validateAnalystDecisionRoutes(
      options.routes ?? parseAnalystDecisionRoutes(process.env.ANALYST_DECISION_ROUTES),
    );
    this.now = options.now ?? Date.now;
    this.events = options.events ?? createAnalystDecisionLogEvents();
    this.toleranceSeconds = options.toleranceSeconds ?? ANALYST_DECISION_SIGNATURE_TOLERANCE_SECONDS;
    this.maxRememberedEvents = options.maxRememberedEvents ?? 50_000;
    this.registerStrategy({
      type: ANALYST_DECISION_RECORDED_EVENT,
      handle: (data) => this.onDecisionRecorded(data),
    });
  }

  registerStrategy(strategy: AnalystDecisionWebhookStrategy): this {
    if (!strategy || typeof strategy.type !== 'string' || strategy.type.length === 0 || typeof strategy.handle !== 'function') {
      throw new Error('invalid analyst decision webhook strategy');
    }
    this.strategies.set(strategy.type, strategy);
    return this;
  }

  /** Immutable snapshot of a routed chain's entries for audit or verification. */
  entriesFor(tenantId: string, routeId: string): readonly AnalystDecisionLogEntry[] {
    return Object.freeze(
      (this.logs.get(chainKey(tenantId, routeId)) ?? []).map((entry) =>
        Object.freeze({ ...entry, ...(entry.reason !== undefined ? { reason: entry.reason } : {}) }),
      ),
    );
  }

  async handle(rawBody: string | undefined, signatureHeader: string | undefined): Promise<AnalystDecisionWebhookResult> {
    const nowSeconds = Math.floor(this.now() / 1000);
    if (typeof rawBody === 'string' && Buffer.byteLength(rawBody, 'utf8') > MAX_ANALYST_DECISION_BODY_BYTES) {
      return failed(413, 'REQUEST_TOO_LARGE');
    }
    const signature = verifyAnalystDecisionSignature(
      signatureHeader,
      rawBody,
      this.secrets,
      nowSeconds,
      this.toleranceSeconds,
    );
    if (!signature.ok) {
      this.emit({ name: 'analyst_decision_log.signature_rejected', reason: signature.reason });
      return failed(
        signature.reason === 'unconfigured' ? 503 : 401,
        signature.reason === 'unconfigured' ? 'WEBHOOK_UNCONFIGURED' : 'INVALID_SIGNATURE',
      );
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(rawBody!);
    } catch {
      return failed(400, 'INVALID_JSON');
    }
    if (
      !isRecord(parsed) ||
      typeof parsed.id !== 'string' ||
      !EVENT_ID.test(parsed.id) ||
      typeof parsed.type !== 'string' ||
      !isRecord(parsed.data)
    ) {
      return failed(400, 'INVALID_EVENT');
    }

    const previous = this.seen.get(parsed.id);
    if (previous) {
      this.emit({
        name: 'analyst_decision_log.webhook_duplicate',
        eventId: parsed.id,
        type: parsed.type,
        duplicateKind: 'event',
      });
      return { status: previous.status, duplicate: true, body: previous.body };
    }

    const strategy = this.strategies.get(parsed.type);
    if (!strategy) {
      this.emit({
        name: 'analyst_decision_log.webhook_refused',
        eventId: parsed.id,
        type: parsed.type,
        reason: 'UNKNOWN_EVENT_TYPE',
      });
      return this.remember(parsed.id, failed(400, 'INVALID_EVENT', { reason: 'unknown_type' }));
    }

    try {
      const result = await strategy.handle(parsed.data);
      if (result.status === 200) {
        const decisionDuplicate = result.duplicate === true;
        this.emit({
          name: decisionDuplicate
            ? 'analyst_decision_log.webhook_duplicate'
            : 'analyst_decision_log.webhook_applied',
          eventId: parsed.id,
          type: parsed.type,
          ...(decisionDuplicate ? { duplicateKind: 'decision' } : {}),
          ...extractAppliedFields(result),
        });
      } else {
        const code = String((result.body.error as { code?: unknown } | undefined)?.code ?? result.status);
        this.emit({
          name: 'analyst_decision_log.webhook_refused',
          eventId: parsed.id,
          type: parsed.type,
          reason: code,
        });
      }
      if (result.status >= 500) return result;
      return this.remember(parsed.id, result);
    } catch {
      this.emit({
        name: 'analyst_decision_log.webhook_refused',
        eventId: parsed.id,
        type: parsed.type,
        reason: 'INTERNAL_ERROR',
      });
      return failed(500, 'INTERNAL_ERROR');
    }
  }

  private async onDecisionRecorded(data: Record<string, unknown>): Promise<AnalystDecisionWebhookResult> {
    const tenantId = data.tenantId;
    if (typeof tenantId !== 'string' || !EVENT_ID.test(tenantId)) {
      return failed(422, 'INVALID_TENANT');
    }

    let jurisdiction: string;
    let route: ResolvedAnalystDecisionRoute;
    try {
      jurisdiction = normalizeAnalystDecisionJurisdiction(data.jurisdiction);
      route = resolveAnalystDecisionRoute(this.routes, jurisdiction);
    } catch (error) {
      if (error instanceof AnalystDecisionRoutingError) {
        this.emit({
          name: 'analyst_decision_log.route_rejected',
          tenantId,
          reason: error.code,
        });
        return failed(422, error.code, { ...error.details });
      }
      throw error;
    }

    let decision: AnalystDecisionInput;
    try {
      decision = validateAnalystDecisionInput(data.decision);
    } catch (error) {
      if (error instanceof AnalystDecisionLogError) {
        return failed(422, 'INVALID_DECISION', { message: error.message });
      }
      throw error;
    }

    const key = decisionKey(tenantId, decision.decisionId);
    const existing = this.decisions.get(key);
    if (existing) {
      return this.duplicateOrConflict(existing, tenantId, jurisdiction, route, decision);
    }

    for (let attempt = 0; attempt < MAX_CONCURRENT_APPEND_RETRIES; attempt += 1) {
      const bucketKey = chainKey(tenantId, route.routeId);
      const entries = this.logs.get(bucketKey) ?? [];
      const last = entries[entries.length - 1];
      if (last && decision.at < last.at) {
        return failed(409, 'DECISION_OUT_OF_ORDER', { lastAt: last.at, at: decision.at });
      }
      let entry: AnalystDecisionLogEntry;
      try {
        entry = await appendAnalystDecision(entries, decision);
      } catch (error) {
        if (error instanceof AnalystDecisionLogError) {
          return failed(422, 'INVALID_DECISION', { message: error.message });
        }
        throw error;
      }

      const raced = this.decisions.get(key);
      if (raced) {
        return this.duplicateOrConflict(raced, tenantId, jurisdiction, route, decision);
      }
      const latest = this.logs.get(bucketKey) ?? [];
      if (latest.length !== entries.length) {
        // Another decision appended while this one was hashing; re-read and relink.
        continue;
      }
      const nextEntries = [...entries, Object.freeze({ ...entry, ...(entry.reason !== undefined ? { reason: entry.reason } : {}) })];
      this.logs.set(bucketKey, nextEntries);
      this.decisions.set(key, {
        tenantId,
        route,
        entry: nextEntries[nextEntries.length - 1],
      });
      return {
        status: 200,
        body: {
          data: {
            tenantId,
            jurisdiction,
            route: publicRoute(route),
            entry: nextEntries[nextEntries.length - 1],
            chain: {
              entries: nextEntries.length,
              headDigest: entry.digest,
            },
          },
        },
      };
    }
    return failed(409, 'CONFLICT', { message: 'analyst decision log changed concurrently; retry' });
  }

  private duplicateOrConflict(
    existing: StoredDecision,
    tenantId: string,
    jurisdiction: string,
    route: ResolvedAnalystDecisionRoute,
    decision: AnalystDecisionInput,
  ): AnalystDecisionWebhookResult {
    if (existing.route.routeId !== route.routeId || !sameDecision(existing.entry, decision)) {
      return failed(409, 'DECISION_CONFLICT', {
        decisionId: decision.decisionId,
        routeId: existing.route.routeId,
      });
    }
    const entries = this.logs.get(chainKey(tenantId, existing.route.routeId)) ?? [];
    return {
      status: 200,
      duplicate: true,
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

  private remember(eventId: string, result: AnalystDecisionWebhookResult): AnalystDecisionWebhookResult {
    if (this.seen.size >= this.maxRememberedEvents) {
      const oldest = this.seen.keys().next().value;
      if (oldest !== undefined) this.seen.delete(oldest);
    }
    this.seen.set(eventId, { status: result.status, body: result.body });
    return result;
  }

  private emit(event: AnalystDecisionLogEvent): void {
    try {
      this.events.emit(event);
    } catch {
      // Observability must never break decision ingestion.
    }
  }
}

function publicRoute(route: ResolvedAnalystDecisionRoute): PublicAnalystDecisionRoute {
  return Object.freeze({
    routeId: route.routeId,
    queue: route.queue,
    matched: route.matched,
  });
}

function extractAppliedFields(result: AnalystDecisionWebhookResult): Record<string, unknown> {
  const data = result.body.data;
  if (!isRecord(data)) return {};
  const route = isRecord(data.route) ? data.route : undefined;
  return {
    ...(typeof data.tenantId === 'string' ? { tenantId: data.tenantId } : {}),
    ...(typeof data.jurisdiction === 'string' ? { jurisdiction: data.jurisdiction } : {}),
    ...(route && typeof route.routeId === 'string' ? { routeId: route.routeId } : {}),
    ...(route && typeof route.queue === 'string' ? { queue: route.queue } : {}),
    ...(route && typeof route.matched === 'string' ? { matched: route.matched } : {}),
    ...(isRecord(data.entry) && typeof data.entry.seq === 'number' ? { seq: data.entry.seq } : {}),
    ...(isRecord(data.entry) && typeof data.entry.decisionId === 'string'
      ? { decisionId: data.entry.decisionId }
      : {}),
    ...(isRecord(data.entry) && typeof data.entry.decision === 'string'
      ? { decisionKind: data.entry.decision }
      : {}),
  };
}
