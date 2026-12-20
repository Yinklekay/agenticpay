# Analyst Decision Log

The analyst decision log records analyst decisions on flagged payment batches as a
tenant-scoped, jurisdiction-routed, hash-chained audit trail. It spans three layers:

- `backend/src/webhooks/analyst_decision_log` — signed webhook ingestion, route resolution,
  per-route hash chains and replay protection.
- `developer-portal/app/analyst_decision_log.ts` — step-up protected recording, route
  inspection and verified log reads for portal operators.
- `contracts/receipt_chain/analyst_decision_log.ts` — the shared entry validation and hash
  chain contract used by both layers.

## Webhook ingestion

`AnalystDecisionWebhook` accepts `analyst.decision.recorded` envelopes signed with
`x-analyst-decision-signature: t=<unix>,v1=<hex>` where the HMAC-SHA256 input is
`"<t>.<raw body>"`. Signatures outside the default 300 second tolerance, bodies above
16 KiB and unparseable envelopes are rejected before dispatch. Secrets are read from
`ANALYST_DECISION_WEBHOOK_SECRETS` (comma-separated, at least 32 characters, supporting
rotation) and multiple secrets are tried during verification.

```ts
const webhook = new AnalystDecisionWebhook({
  routes: parseAnalystDecisionRoutes('US-CA:us_west:us-west-queue,*:default:global-queue'),
});
const response = await webhook.handle(rawBody, signatureHeader);
```

Event types are dispatched through registered strategies. Unknown event types are still
remembered by event id and refused with `400 INVALID_EVENT` rather than failing open.

### Jurisdiction routing

Routes are configured with `ANALYST_DECISION_ROUTES` using the
`JURISDICTION:routeId:queue` comma-separated format (for example
`US-CA:us_west:us-west-queue,US:us:us-queue,*:default:global-queue`). Jurisdictions are
normalized to upper case (`us-ca` → `US-CA`) and must match `^[A-Z]{2}(?:-[A-Z0-9]{1,3})?$`.
Resolution precedence is:

1. exact region (`US-CA`)
2. country (`US`)
3. wildcard (`*`, reported as `matched: "default"`)

If no route matches, the webhook returns `422 JURISDICTION_UNROUTED` and the portal returns
the same error. There is no implicit fallback queue. Route ids and queue names are
reported without exposing the configured jurisdiction key in responses.

### Chains, dedupe and ordering

- Each `(tenantId, routeId)` has an independent hash chain starting at
  `ANALYST_DECISION_GENESIS_DIGEST`. Entries include `previousDigest` and `digest` and are
  appended in nondecreasing `at` order. Decisions with `at` earlier than the last entry
  return `409 DECISION_OUT_OF_ORDER` with `{ lastAt, at }`.
- A `(tenantId, decisionId)` can only exist on one route with one immutable payload.
  Replaying identical content returns `200` with `duplicate: true` and the current chain.
  Reusing the id with different content or on a different route returns
  `409 DECISION_CONFLICT` with `{ decisionId, routeId }`.
- Webhook event ids are deduplicated by cached response (up to 50,000 remembered events);
  retries of applied events return the cached response with `duplicate: true` instead of
  appending again.
- Concurrent appends to the same chain are retried (up to three attempts) before returning
  `409 CONFLICT`; the decision map is rechecked after each append to preserve decision-id
  uniqueness.
- Entry validation is delegated to `validateAnalystDecisionInput`. Reject decisions require
  a non-empty reason, entry ids are unique, and decision kinds are `approve`, `reject`,
  `hold` or `release`.

## Portal endpoints

All handlers accept a `Request` and `AnalystDecisionPortalDeps`, and tenants are configured
with `ANALYST_DECISION_TENANTS` (comma-separated). Unknown tenants return `404 UNKNOWN_TENANT`;
malformed tenant ids return `422 INVALID_TENANT`.

- `POST /analyst_decision_log/record` (`handleRecordAnalystDecision`) requires an admin
  operator session, step-up verification and an `Idempotency-Key` matching
  `^[A-Za-z0-9_-]{16,128}$` (scoped per operator). Bodies are limited to 8 KiB. The first
  successful response is cached for 24 hours; retries with the same key and payload return
  the cached response with `idempotent-replayed: true`, while reusing a key with different
  content returns `409 IDEMPOTENCY_KEY_REUSED`. In-flight duplicates share the pending
  promise so concurrent retries cannot double-append.
- `POST /analyst_decision_log/resolve` (`handleResolveAnalystRoute`) requires an operator
  session and returns `{ data: { tenantId, jurisdiction, route } }`.
- `POST /analyst_decision_log/get` (`handleGetAnalystDecisionLog`) requires an operator
  session, returns the chain entries and runs `verifyAnalystDecisionLog`. A valid chain
  reports `chain: { entries, headDigest, valid: true, checked }`; tampering reports
  `valid: false` with `brokenAt` and `reason` (`digest` or `link`).

Portal errors use `ANALYST_DECISION_PORTAL_HTTP_STATUS`: `400` invalid input/body too large
(`413` for size), `401` authentication, `403` step-up, `404` unknown tenant, `409` conflicts
and replay key reuse, `422` invalid jurisdiction/route target/decision, `500` invalid server
routing configuration.

## Observability

Both layers emit structured JSON events through an injectable writer and maintain counters
keyed by event name (and machine reason for refusals). Sink/writer failures are swallowed so
observability never breaks recording or reads.

- Webhook events (`service: "analyst-decision-log"`): `signature_rejected`,
  `webhook_applied`, `webhook_duplicate` (`duplicateKind: "event" | "decision"`),
  `webhook_refused`, `route_rejected`.
- Portal events: `analyst_decision_log.recorded`, `record_replayed`, `record_rejected`
  (with `reason` code), `route_resolved`, `route_rejected`, `log_viewed`, `log_invalid`
  (with `reason`), stored both in the in-memory counter snapshot and emitted as JSON lines.

Decision rationale text (`reason`) is intentionally excluded from all events, logs and
error messages; only machine codes, ids, route metadata and digests are emitted.

## Response and error codes

| Code | HTTP | Meaning |
| --- | --- | --- |
| `INVALID_EVENT` | 400 (webhook) | Malformed envelope or unknown event type |
| `SIGNATURE_INVALID` | 401 (webhook) | Missing/invalid signature or timestamp outside tolerance |
| `WEBHOOK_NOT_CONFIGURED` | 503 (webhook) | No webhook secrets configured |
| `PAYLOAD_TOO_LARGE` | 413 (webhook) | Body above 16 KiB |
| `INVALID_TENANT` | 422 | Tenant id fails validation |
| `UNKNOWN_TENANT` | 404 | Tenant not in `ANALYST_DECISION_TENANTS` |
| `INVALID_JURISDICTION` | 422 | Jurisdiction fails normalization/format |
| `INVALID_ROUTE` | 500 (portal) / 422 (webhook) | Route configuration invalid |
| `JURISDICTION_UNROUTED` | 422 | No configured route matches |
| `INVALID_DECISION` | 422 | Contract validation failed |
| `DECISION_CONFLICT` | 409 | Same `decisionId` on another route or with different content |
| `DECISION_OUT_OF_ORDER` | 409 | `at` earlier than last chain entry |
| `CONFLICT` | 409 | Concurrent append retries exhausted |
| `IDEMPOTENCY_KEY_REQUIRED` / `IDEMPOTENCY_KEY_REUSED` | 400 / 409 | Portal replay key missing or reused with different payload |
| `INVALID_INPUT` / `BODY_TOO_LARGE` | 400 / 413 | Portal request parsing and size limits |

## Testing

```bash
# Backend webhook and routing
cd backend && npx vitest run src/webhooks/analyst_decision_log/index.test.ts

# Developer portal handlers
cd developer-portal && npx vitest run app/analyst_decision_log.test.ts
```
