# dynamodb-level — specification

An [`abstract-level`](https://github.com/Level/abstract-level) **v1** database backed by a single
Amazon DynamoDB table. First target: the self-hosted
[TinaCMS](https://tina.io/docs/self-hosted/overview) data layer, which accepts any
`abstract-level` v1 instance as its `databaseAdapter` and only ships adapters for Upstash Redis
(REST) and MongoDB. The package is generic: nothing in it is specific to TinaCMS, and it must pass
the `abstract-level` v1 compliance suite.

Status: implemented in v0.1.0 (2026-12-11); see "Implementation notes" at the end for what the
implementation changed or clarified. License: Apache-2.0 (same as the TinaCMS adapters).
npm name `dynamodb-level` was free on 2026-12-11.

## 1. Goals and non-goals

Goals:

- Fully serverless index for a TinaCMS backend running on AWS Lambda: no VPC, no cluster, cost
  close to zero at CMS scale (on-demand billing).
- Correct ordered iteration (`gt`/`gte`/`lt`/`lte`, `reverse`, `limit`), including the
  `￿` upper-bound sentinel TinaCMS uses.
- Several independent databases in one table (`namespace`), so one table can serve several sites
  or environments, with optional IAM isolation per namespace.
- Pass the `abstract-level` v1 test suite against DynamoDB Local.

Non-goals (v1):

- Snapshots (`supports.snapshots = false`).
- Cross-call transactions; atomic `batch()` beyond 100 operations (see 5.4).
- Values larger than the DynamoDB item limit after compression (see 4.3); S3 offload is a v2
  option.
- `abstract-level` v2 (promise API). Track it in the roadmap: TinaCMS
  (`@tinacms/graphql`) depends on `abstract-level ^1.0.4` as of 2026-12.

## 2. What TinaCMS actually calls

Read from `@tinacms/graphql` (2026-12) to size the work. The adapter must support all of
`abstract-level` v1, but these paths matter most:

| Call | Use in TinaCMS |
|---|---|
| `sublevel(name, { separator: '\u001D', valueEncoding: 'json' })` | every collection, folder and index lives in a sublevel; keys reach the adapter prefixed with `\u001D<name>\u001D` |
| `get`, `put`, `batch` (many `put`, a few `del`) | document storage and index maintenance |
| `iterator({ gte, lte, gt, lt, reverse, limit })` | list queries; default bounds `gte: ''`, `lte: '￿'`; filter suffixes use `prefix + '￿'` as upper bound |
| `keys()`, `values()` | reindexing and lookups |
| `clear()` | full reindex of a sublevel |

Values reach the adapter as UTF-8 strings (the `json` encoding is applied by `abstract-level`
above the adapter). The adapter declares `encodings: { utf8: true }`.

## 3. Public API

```ts
import { DynamoDBLevel } from 'dynamodb-level'

const db = new DynamoDBLevel({
  tableName: 'cms-index',          // required
  namespace: 'acme-site:staging',  // required, partition key value
  client,                          // optional DynamoDBClient (@aws-sdk/client-dynamodb v3)
  clientConfig: { region: 'eu-central-1' }, // used when client is omitted
  consistentRead: true,            // default true
  compressThreshold: 64 * 1024,    // bytes; values above are gzip-compressed; default 64 KiB
  pageSize: 100,                   // iterator Query page size; default 100
  maxRetries: 8,                   // unprocessed items / throttling retries
  debug: false,
})
```

- Constructor options extend `AbstractDatabaseOptions` (`keyEncoding`, `valueEncoding`).
- `db.type` returns `'dynamodb-level'`.
- `_open` checks the table exists (`DescribeTable`) unless `skipTableCheck: true`; it never
  creates the table (infrastructure belongs to IaC; see 7).
- Exports the `ManifestFeatures` it supports: `permanence: true`, `snapshots: false`,
  `getMany: true`, `keyIterator: true`, `valueIterator: true`, `iteratorNextv: true`,
  `iteratorAll: true`, `clear: true`, `seek: false` (v1; see roadmap), `createIfMissing: false`,
  `errorIfExists: false`, `encodings: { utf8: true }`.

## 4. Data model

Single table, on-demand billing.

| Attribute | Type | Content |
|---|---|---|
| `pk` | S (partition key) | `namespace` |
| `sk` | **B** (sort key) | the key, encoded as **UTF-16BE code units** |
| `v` | S | the value, when not compressed |
| `z` | B | the value, gzip-compressed, when its UTF-8 size exceeds `compressThreshold` |

### 4.1 Why a binary sort key in UTF-16BE

`abstract-level` with `utf8` keys orders keys like JavaScript string comparison, that is by UTF-16
code units. DynamoDB orders a binary sort key by unsigned bytes. Encoding each code unit as two
big-endian bytes makes the byte order **identical** to JavaScript order, including:

- `￿` (FF FF) sorts after every BMP character and after surrogate pairs (D8..DF), exactly
  like in JavaScript, so `lte: prefix + '￿'` behaves as TinaCMS expects;
- the sublevel separator `\u001D` keeps its place.

Do **not** use percent-encoding or UTF-8 strings for the sort key: percent-encoding is not
order-preserving (`é` would sort before `a`), and UTF-8 orders supplementary characters after
`￿`, which TinaCMS uses as an upper bound.

Empty key: `abstract-level` v1 **allows** the empty string as a key (its compliance suite writes
one), but DynamoDB refuses an empty binary key value. The empty key is stored as the single byte
`0x00`: every other key encodes to an even number of bytes (at least two), so `0x00` sorts first
and cannot collide. Bounds of `''` use the same encoding, so no special case is needed.

### 4.2 Key size

DynamoDB limits a sort key to 1024 bytes, so a key is limited to 512 UTF-16 code units. Writes of a
longer key fail with a `ModuleError` code `LEVEL_INVALID_KEY` and a message that names the limit.
Document it: TinaCMS index keys contain field values (for example a title) plus the file path.

### 4.3 Value size

DynamoDB limits an item to 400 KB. Values above `compressThreshold` are stored gzip-compressed in
`z` (and `v` removed). A value still too large after compression fails with
`LEVEL_INVALID_VALUE`, naming the size. S3 offload for large values is a roadmap item.

## 5. Operations

All private methods follow the `abstract-level` **v1 callback** contract and call back with
`this.nextTick`. Errors are `ModuleError` with the standard codes.

### 5.1 `_get(key, options, cb)` / `_getMany(keys, options, cb)`

- `GetItem` with `ConsistentRead` per option.
- Not found: `LEVEL_NOT_FOUND`.
- `_getMany`: `BatchGetItem` in chunks of 100, retry `UnprocessedKeys` with backoff, return
  results in input order (`undefined` for missing keys).

### 5.2 `_put(key, value, options, cb)` / `_del(key, options, cb)`

- `PutItem` / `DeleteItem`. `_del` of a missing key succeeds (level semantics).

### 5.3 Iterator: `_iterator(options)`

Translate options into one `Query` per page:

- key condition `pk = :ns`, and on `sk`:
  - both bounds: `sk BETWEEN :lo AND :hi` (inclusive), then drop an exclusive bound's exact match
    client-side;
  - one bound: `>=`, `>`, `<=`, `<` directly;
  - no bound: partition only.
- `ScanIndexForward = !reverse`.
- `limit`: stop after `limit` entries overall (`-1` / `Infinity` = no limit); the per-call
  `Limit` is `min(pageSize, remaining)`.
- `keys: false` or `values: false`: use `ProjectionExpression` (`sk` only for key iterators).
- Pagination with `LastEvaluatedKey`; buffer one page.
- Implement `_next`, `_nextv(size, options, cb)` and `_all(options, cb)`; `_seek` not in v1.
- Iterators see the data as of each page read (no snapshot); document it.

### 5.4 `_batch(operations, options, cb)`

- Up to 100 operations: `TransactWriteItems`, atomic.
- Above 100: `BatchWriteItem` in chunks of 25, **not atomic**; retry `UnprocessedItems` with
  exponential backoff and jitter up to `maxRetries`, then fail with code `LEVEL_IO_ERROR` and the
  number of unprocessed operations.
- Optional `atomicBatches: 'strict'` makes batches above 100 fail instead (for callers that need
  atomicity).
- Duplicate keys inside one transaction are not allowed by DynamoDB: collapse operations on the
  same key, keeping the last one, before sending.

### 5.5 `_clear(options, cb)`

- Iterate keys-only over the range (same translation as 5.3, honours `limit` and `reverse`) and
  delete with `BatchWriteItem` (chunks of 25, retries). Not atomic.

### 5.6 Errors and retries

- Throttling and 5xx: rely on the SDK retry strategy (`maxAttempts`) plus the explicit
  unprocessed-items loop.
- `ConditionalCheckFailed` is not used in v1.
- Any other AWS error: `ModuleError` with code `LEVEL_IO_ERROR` and the AWS error as `cause`.

## 6. Tests

- `abstract-level` v1 compliance suite (`require('abstract-level/test')`) with `tape`, against
  **DynamoDB Local** (Docker) in CI; one namespace per test run.
- Ordering tests: BMP characters, `\u001D`, accented letters, surrogate pairs, `￿` bounds,
  exclusive and inclusive bounds, reverse with limit across several pages (`pageSize: 2`).
- Size limits: key of 512 and 513 code units; value just below and above the compression threshold
  and above 400 KB.
- Batch: 100 (transaction) and 101+ (batch write) operations; duplicate keys; injected
  `UnprocessedItems`.
- TinaCMS integration test: `createDatabase({ databaseAdapter: new DynamoDBLevel(...),
  gitProvider: <in-memory fake> })`, index a sample content folder, run list queries with filters
  and sorts, compare with the same run on `memory-level`.

## 7. Infrastructure and IAM (documented, not created by the package)

Table: `pk` S HASH, `sk` B RANGE, `PAY_PER_REQUEST`, encryption at rest (AWS-owned or a customer
key), no TTL. Point-in-time recovery is optional: the index can be rebuilt from git.

Minimal IAM policy for one namespace:

```json
{
  "Effect": "Allow",
  "Action": [
    "dynamodb:DescribeTable", "dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:Query",
    "dynamodb:PutItem", "dynamodb:DeleteItem", "dynamodb:BatchWriteItem"
  ],
  "Resource": "arn:aws:dynamodb:<region>:<account>:table/<table>",
  "Condition": { "ForAllValues:StringEquals": { "dynamodb:LeadingKeys": ["acme-site:staging"] } }
}
```

`TransactWriteItems` needs the underlying `PutItem` / `DeleteItem` permissions. Provide Terraform
and CloudFormation examples in `examples/`.

## 8. Deliverables

- TypeScript source, ESM and CJS builds, type definitions, Node.js ≥ 20.
- Dependencies: `abstract-level@^1.0.4`, `module-error`, `@aws-sdk/client-dynamodb` (peer or
  regular dependency; decide and document).
- README: usage with TinaCMS self-hosted, table and IAM examples, limits (key 512 code units,
  value 400 KB after compression, non-atomic large batches), cost notes.
- CI: lint, unit tests, compliance suite on DynamoDB Local, npm publish with provenance.

## 9. Roadmap

- S3 offload for large values, optional per-namespace metrics. `_seek` and `abstract-level` 3
  shipped in v0.2.0 (section 11); drop the v1 entry point once TinaCMS moves to `abstract-level` 3.

## 10. Implementation notes (v0.1.0)

- **Empty key**: see 4.1; the first draft wrongly assumed empty keys were forbidden.
- **Order compared with other stores**: UTF-16BE gives JavaScript string order, the order of
  `memory-level` with `storeEncoding: 'utf8'`. LevelDB, Redis and the default `memory-level`
  (`buffer` store) compare UTF-8 bytes instead; the two orders differ only for characters outside
  the BMP, which UTF-8 stores sort after `U+FFFF`. The tests compare with the utf8-store
  `memory-level`.
- **Values with lone surrogates**: DynamoDB strings are UTF-8, so the SDK turns a lone surrogate
  in a value into `U+FFFD`. Keys are not affected (binary). JSON written by TinaCMS never contains
  lone surrogates.
- **Exclusive bounds**: `gt`/`lt` alone map to `>`/`<`; with both bounds, `BETWEEN` plus a
  client-side drop of the exact bound. Ranges with `lower > upper` (or equal with an exclusive
  side) return nothing without calling DynamoDB, since `BETWEEN` rejects them.
- **`nextv(size)`** reads as many pages as needed to return `size` entries (or the end of the
  range), not one page per call.
- **Retries**: `TransactWriteItems` is retried on `TransactionConflict` and
  `TransactionInProgressException` up to `maxRetries`.
- **Open** also checks the key schema (`pk` S HASH, `sk` B RANGE) and fails with
  `LEVEL_DATABASE_NOT_OPEN` otherwise.
- **Dependency choice**: `@aws-sdk/client-dynamodb` is a peer dependency (the Lambda runtime ships
  it); `abstract-level` and `module-error` are regular dependencies.
- **Build**: tsup for ESM/CJS, `tsc` for declarations (tsup's declaration bundler fails with
  TypeScript 7).
- **Tests run** (DynamoDB Local 3.3.2, Node 25): codec 43 assertions, DynamoDB behaviour 85,
  `abstract-level` suite 3772 (page sizes 3 and 100), TinaCMS end to end 13
  (`@tinacms/graphql` 4.1.0).

## 11. abstract-level 3 (v0.2.0)

- Two entry points over one DynamoDB mapping (`src/core.ts`, no abstract-level import):
  `dynamodb-level` implements `abstract-level` 3, `dynamodb-level/v1` keeps `abstract-level` 1 for
  TinaCMS (`@tinacms/graphql` still depends on `^1.0.4`). The v1 package is a dependency under the
  npm alias `abstract-level-1`. Same table layout, so both read each other's data.
- abstract-level 3 changes handled: promise private API, `get()` yields `undefined`, `has()` and
  `hasMany()` (key-only projection), `seek()` (no longer optional in the 3.x suite: the cursor
  restarts its Query at the target, intersected with the original range), iterator `signal`
  (passed to the AWS SDK as `abortSignal`, rejects with `AbortError` / `LEVEL_ABORTED`).
- Not supported: implicit and explicit snapshots (DynamoDB has no read snapshot across pages).
- Verified against DynamoDB Local: abstract-level 3 suite 3722/3722 and abstract-level 1 suite
  3772/3772, both with page sizes 3 and 100; own tests 94 (v3) and 85 (v1); TinaCMS e2e 13/13 on v1.
