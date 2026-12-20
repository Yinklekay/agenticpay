# Settlement Batch with Resumable Progress

Issue #1738. A settlement batch groups escrow releases into one deterministic,
ordered unit of work. The shared contract validates and plans the batch, records
one terminal outcome per item in a hash-chained journal, and verifies a
checkpoint digest. The mobile feature runs the plan through a transport and
persists the verified checkpoint after every item, so an interrupted batch
resumes at the next unsettled item without repeating settled work.

## Contract (`contracts/escrow/settlement_batch/index.ts`)

### Planning

`createSettlementBatchPlan(input)` validates a batch and normalizes it into an
immutable plan with a SHA-256 `digest`:

- `batchId`, `accountId`, `itemId`, `escrowId` and `recipient`: identifiers
  matching `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`.
- `items`: 1–500 entries. `itemId` and `escrowId` must each be unique within the
  batch. `amountMinor` is a positive integer decimal string (up to 38 digits),
  `asset` matches `^[A-Za-z0-9]{1,12}$` and is upper-cased, and optional `memo`
  is a non-empty string of at most 140 characters.
- Items are sorted by `itemId`, so the same set of items produces the same
  digest regardless of caller order. The digest covers the schema version,
  batch id, account id and ordered item fields (including `memo`).

`createSettlementBatchProgress(plan)` creates the empty `open` checkpoint:
`completed: 0`, `nextItemId` pointing at the first sorted item, `headDigest`
equal to `SETTLEMENT_BATCH_GENESIS_DIGEST` and a `checkpointDigest` covering the
whole progress state.

### Recording outcomes

`recordSettlementOutcome(plan, progress, input, { events? })` appends a terminal
outcome in plan order and returns `{ progress, outcome, applied }`:

- `settled` requires a valid `receiptId` and no `reason`.
- `rejected` requires an uppercase machine `reason` code matching
  `^[A-Z][A-Z0-9_]{2,63}$` and no `receiptId`.
- `at` is a non-negative integer Unix timestamp and must not move backwards
  within the batch.
- Outcomes are recorded strictly in sorted item order; recording a later item
  first fails with `OUT_OF_ORDER` and reports the expected `itemId`.
- Replaying the identical terminal outcome for an already recorded item is
  idempotent (`applied: false`) and returns the existing progress unchanged,
  even after the batch is complete. Different fields for the same item fail
  with `OUTCOME_CONFLICT`.
- Each journal entry is frozen and hash-chained: its digest covers schema
  version, batch id, batch digest, sequence, item id, status, receipt id or
  reason, timestamp and `previousDigest`. The progress `checkpointDigest`
  covers every entry plus status, counts, next item and head digest.

### Verification and persistence

`verifySettlementBatchProgress(plan, progress)` never throws on malformed input
and returns `{ valid, reasons, completed, total, nextItemId }`. It checks plan
validity and digest, batch/account bindings, outcome sequence, terminal fields,
chain links, next item, completion status, head digest and checkpoint digest.

`encodeSettlementBatchState(plan, progress)` verifies the pair and serializes
the batch and progress as JSON; `decodeSettlementBatchState(encoded)` recomputes
the plan digest and verifies every chain link and the checkpoint digest before
returning a frozen state. Tampered, truncated, unsupported or oversized state
fails with `CORRUPT_STATE`.

`computeSettlementItemIdempotencyKey(plan, itemId)` returns a deterministic
SHA-256 key per `(plan digest, itemId)` for the settlement transport.

### Errors (`SettlementBatchError.code`)

| Code | Meaning |
| --- | --- |
| `INVALID_BATCH` | Batch shape, identifier, item, limit or uniqueness validation failed |
| `INVALID_OUTCOME` | Outcome shape, terminal fields, timestamp or item id is invalid |
| `PLAN_MISMATCH` | Plan is corrupt or progress belongs to another batch/account/digest |
| `OUT_OF_ORDER` | Outcome is for an item other than the next plan item |
| `OUTCOME_CONFLICT` | The item already has a different terminal outcome |
| `INVALID_PROGRESS` | Progress is malformed, tampered or already complete |
| `CORRUPT_STATE` | Persisted JSON does not decode into a verified state |

### Observability

`createSettlementBatchEvents(write?)` returns `{ emit, snapshot }` and writes
`settlement_batch.*` JSON lines with `service: "settlement-batch"`. Counter keys
are `<event>.<status>` when an outcome status is present, otherwise
`<event>.<reason>`, lower-cased. Events never include recipients, amounts or
memos.

- Contract: `planned`, `batch_rejected`, `outcome_recorded`,
  `outcome_replayed`, `outcome_rejected` (failure code as `reason`).
- Runner: `started`, `resumed`, `paused` (`chunk_limit`, `transport_failed`,
  `invalid_transport_response`, `persistence_failed`) and `completed`.

Sink/writer failures are swallowed so observability never breaks settlement.

## Mobile runner (`mobile/src/features/settlement_batch.ts`)

`new SettlementBatchRunner({ accountId, transport, storage?, events?, nowSeconds?, maxItemsPerRun? })`

- `transport.settleItem({ batchId, batchDigest, item, seq, idempotencyKey })`
  resolves to `{ status: 'settled', receiptId }` or
  `{ status: 'rejected', reason }`. It should deduplicate on the deterministic
  `idempotencyKey` so retries after a crash are safe.
- `storage` is a small key/value adapter (`load`, `save`, `remove`) keyed by
  `settlement_batch:v1:<accountId>:<batchId>`. `createMemorySettlementBatchStorage()`
  is provided for tests and prototypes; production uses the platform's durable
  key-value store.
- `start(batch)` plans the batch and starts fresh, or resumes the stored
  checkpoint when the same account, batch id and plan digest already exist.
  Storing different contents for the same batch id fails with
  `RESUME_CONFLICT` and leaves the stored checkpoint intact.
- `resume(batchId)` loads, verifies and continues saved progress. It throws
  `PROGRESS_NOT_FOUND` when no checkpoint exists and `CORRUPT_PROGRESS` when
  stored state fails verification.
- `getProgress(batchId)` returns verified progress (or `null`) without network
  calls; `clear(batchId)` removes saved progress.
- `maxItemsPerRun` yields with `status: 'paused'` and reason `chunk_limit` so
  long batches can be driven from foreground UI tasks and resumed later.

For each pending item the runner settles through the transport, validates the
response, records the terminal outcome, and persists the verified checkpoint
before advancing. A transport error, invalid transport response or storage
failure stops the run (throwing `TRANSPORT_FAILED`,
`INVALID_TRANSPORT_RESPONSE` or `PERSISTENCE_FAILED`) with the previously saved
checkpoint untouched; the next `resume` retries the same item with the same
idempotency key. `recordedAt` is taken from `nowSeconds` and clamped to be
nondecreasing so a device clock moving backwards cannot invalidate a resumed
batch. Concurrent calls for the same batch on one runner fail with
`RUN_IN_PROGRESS`.

`SettlementBatchRunError.code` values: `INVALID_OPTIONS`, `INVALID_BATCH_ID`,
`PROGRESS_NOT_FOUND`, `RESUME_CONFLICT`, `CORRUPT_PROGRESS`, `ACCOUNT_MISMATCH`,
`RUN_IN_PROGRESS`, `TRANSPORT_FAILED`, `INVALID_TRANSPORT_RESPONSE`,
`PERSISTENCE_FAILED`.

## Testing

```bash
# Contract tests
cd agenticpay && npx --yes -p vitest@4.1.12 vitest run contracts/escrow/settlement_batch/index.test.ts

# Mobile runner tests
cd agenticpay && npx --yes -p vitest@4.1.12 vitest run mobile/src/features/settlement_batch.test.ts
```

The contract tests cover deterministic planning and limits, canonical
normalization, ordered/idempotent/conflicting outcomes, hash-chain and checkpoint
tamper detection, encode/decode corruption handling, deterministic idempotency
keys and event-sink failures. The mobile tests cover happy-path ordering,
resume after transport failure, plan conflict detection, chunked pauses,
invalid transport responses, persistence failures, corrupt stored state,
concurrent-run serialization, option validation and a failing event sink.
