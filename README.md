# dynamodb-level

An [`abstract-level`](https://github.com/Level/abstract-level) database backed by one Amazon
DynamoDB table. No VPC, no cluster, no external service: a natural store for AWS Lambda.

Two entry points, sharing the same DynamoDB mapping and table layout:

| Import | Implements | For |
|---|---|---|
| `dynamodb-level` | `abstract-level` 3 | current Level ecosystem (`get()` yields `undefined`, `has()`, `seek()`, abort signals) |
| `dynamodb-level/v1` | `abstract-level` 1 | consumers still on `abstract-level` 1, such as TinaCMS |

Both pass the `abstract-level` compliance suite of their major version. Since they store data the
same way, a table written through one entry point can be read through the other.

The first use case is the index of a self-hosted [TinaCMS](https://tina.io/docs/self-hosted/overview)
backend: TinaCMS accepts any `abstract-level` 1 database as its `databaseAdapter`, but ships
adapters only for Upstash Redis and MongoDB. On-demand DynamoDB costs next to nothing at CMS scale.

## Install

```sh
npm install dynamodb-level @aws-sdk/client-dynamodb
```

Node.js 20 or later. `@aws-sdk/client-dynamodb` v3 is a peer dependency, so the AWS Lambda runtime
or your application provides it.

## Use

```ts
import { DynamoDBLevel } from 'dynamodb-level'

const db = new DynamoDBLevel({ tableName: 'app-data', namespace: 'orders', valueEncoding: 'json' })

await db.put('order:42', { total: 12 })
await db.get('order:404')                // undefined
await db.has('order:42')                 // true, without reading the value
for await (const [key, value] of db.iterator({ gte: 'order:', lt: 'order;' })) { /* ... */ }
```

## Use with TinaCMS

TinaCMS (`@tinacms/graphql`) depends on `abstract-level` 1: import from `dynamodb-level/v1`.

```ts
// tina/database.ts
import { createDatabase, createLocalDatabase } from '@tinacms/datalayer'
import { DynamoDBLevel } from 'dynamodb-level/v1'
import { GitHubProvider } from 'tinacms-gitprovider-github' // or any Git provider

const isLocal = process.env.TINA_PUBLIC_IS_LOCAL === 'true'

export default isLocal
  ? createLocalDatabase()
  : createDatabase({
      databaseAdapter: new DynamoDBLevel({
        tableName: process.env.CMS_INDEX_TABLE!,   // e.g. 'cms-index'
        namespace: process.env.CMS_INDEX_NAMESPACE!, // e.g. 'acme-site:main'
        clientConfig: { region: process.env.AWS_REGION },
      }),
      gitProvider: new GitHubProvider({ /* ... */ }),
      namespace: process.env.GITHUB_BRANCH,
    })
```

Build the index once with `tinacms build`, which reindexes the content into the configured
database. From then on the backend keeps it in sync on every save.

## Options

```ts
new DynamoDBLevel({
  tableName: 'cms-index',           // required, existing table
  namespace: 'acme-site:staging',   // required, partition key value
  client,                           // optional DynamoDBClient
  clientConfig: { region: 'eu-central-1' }, // used when client is omitted
  consistentRead: true,             // strongly consistent reads (default true)
  compressThreshold: 64 * 1024,     // gzip values above this many UTF-8 bytes (default 64 KiB)
  pageSize: 100,                    // items per Query page for iterators and clear()
  maxRetries: 8,                    // unprocessed items and transaction conflicts
  atomicBatches: 'auto',            // 'strict' rejects batches that cannot be atomic
  skipTableCheck: false,            // skip DescribeTable on open
  debug: false,                     // log every DynamoDB call with console.debug
  // and the abstract-level options: keyEncoding, valueEncoding
})
```

`consistentRead` can also be passed per call: `db.get(key, { consistentRead: false })`, and the
same on `getMany()`, `has()`, `hasMany()` and the iterators.

## Table and IAM

The package never creates its table: infrastructure belongs to your IaC. The table needs:

| Attribute | Type | Key |
|---|---|---|
| `pk` | String | partition key (the namespace) |
| `sk` | Binary | sort key (the encoded key) |

On-demand billing, encryption at rest, no TTL. Point-in-time recovery is optional, since the
index can always be rebuilt from git.

Ready-made examples: [Terraform](examples/terraform/main.tf) and
[CloudFormation](examples/cloudformation/table.yaml). Both scope each runtime role to its
namespace with the `dynamodb:LeadingKeys` condition, so one table can safely serve several sites
or environments.

Actions needed: `DescribeTable` (unless `skipTableCheck`), `GetItem`, `BatchGetItem`, `Query`,
`PutItem`, `DeleteItem`, `BatchWriteItem`. Atomic batches use `TransactWriteItems`, which is
authorized through the `PutItem` and `DeleteItem` permissions.

`tableDefinition(tableName)` returns the `CreateTableCommand` input, for scripts and tests.

## How keys are stored

The sort key is binary: each UTF-16 code unit of the key is written as two big-endian bytes.
DynamoDB compares binary keys byte by byte, which gives exactly JavaScript string order. This
matters for TinaCMS, which bounds its range queries with `prefix + '￿'`: every key under the
prefix sorts below that bound, including characters outside the Basic Multilingual Plane such as
emoji.

This order is the one of `memory-level` with `storeEncoding: 'utf8'`. Stores that compare UTF-8
bytes (LevelDB, the default `memory-level`, Redis) differ only for characters outside the BMP,
which they sort after `U+FFFF`.

The empty key, valid in `abstract-level` but impossible as an empty binary in DynamoDB, is stored
as the single byte `0x00`, which sorts before every other key.

## Limits

| Limit | Value | Error |
|---|---|---|
| Key length | 512 UTF-16 code units (1024-byte DynamoDB sort key) | `LEVEL_INVALID_KEY` |
| Value size | about 400 KB after gzip (DynamoDB item limit) | `LEVEL_INVALID_VALUE` |
| Atomic batch | 100 distinct keys (`TransactWriteItems`), 4 MB in total | above: written non-atomically, or `LEVEL_NOT_SUPPORTED` with `atomicBatches: 'strict'` |
| Snapshots | none, implicit or explicit: iterators read page by page and see concurrent writes | `db.snapshot()` throws `LEVEL_NOT_SUPPORTED` |

Other notes:

- Values are stored as DynamoDB strings (UTF-8). A lone surrogate in a value (not in a key)
  comes back as `U+FFFD`. JSON values written by TinaCMS are not affected.
- TinaCMS index keys embed field values (a title, for instance) and the file path. Fields
  indexed for sorting should stay well under 512 characters.
- Several operations on the same key inside one batch are collapsed to the last one, because
  DynamoDB refuses a transaction that touches an item twice. The result is the same.
- `clear()` and batches above 100 operations are not atomic. Unprocessed items are retried with
  exponential backoff; after `maxRetries` the call fails with `LEVEL_IO_ERROR` and the number of
  operations left.
- Any other DynamoDB error is reported as `LEVEL_IO_ERROR`, with the AWS error as `cause`.
- `seek()` (abstract-level 3 entry point) restarts the Query at the target, within the original
  range; already yielded entries still count towards `limit`.
- An iterator's `signal` (abstract-level 3) aborts the DynamoDB request in flight and rejects
  with an `AbortError` (`LEVEL_ABORTED`).
- `has()` and `hasMany()` project the key only, so they read no value.

## Cost

With on-demand billing you pay per request and per GB stored. A CMS index holds a few megabytes
and sees a handful of writes per save, so the table costs cents per month. A full reindex writes
each document and each index entry once. See
[DynamoDB pricing](https://aws.amazon.com/dynamodb/pricing/on-demand/).

## Development

```sh
npm install
npm run dynamodb-local   # DynamoDB Local in Docker on port 8000
npm test                 # codec, then for abstract-level 3 and 1: DynamoDB behaviour and the
                         # compliance suite, plus TinaCMS end to end on the v1 entry point
```

Without Docker, DynamoDB Local also runs from its jar
(`java -Djava.library.path=./DynamoDBLocal_lib -jar DynamoDBLocal.jar -inMemory`).
`DYNAMODB_ENDPOINT` (default `http://localhost:8000`) and `DYNAMODB_TABLE` select the target.
`PAGE_SIZE` sets the page size of the compliance run (default 3, to cross page boundaries
everywhere). `LEVEL_API=1` runs a test file against the `dynamodb-level/v1` entry point.

The TinaCMS test indexes a small content folder with the real `@tinacms/graphql` engine, runs
list queries with filters, sorts and pagination plus a mutation, and compares every answer with
the same run on `memory-level`.

## License

Apache-2.0
