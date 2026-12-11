// End-to-end check with the TinaCMS data layer: index a content folder, run list queries with
// filters and sorts, save a document, and compare every answer with memory-level.
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'tape'
import { MemoryLevel } from 'memory-level-1'
import { buildSchema, createDatabase, FilesystemBridge, resolve } from '@tinacms/graphql'
import { ensureTable, factory } from './helpers.js'

// TinaCMS depends on abstract-level 1: this test runs with LEVEL_API=1 (dynamodb-level/v1).
if (process.env.LEVEL_API !== '1') throw new Error('Run test/tina.ts with LEVEL_API=1')

await ensureTable()

const config: any = {
  schema: {
    collections: [{
      name: 'post',
      label: 'Posts',
      path: 'content/posts',
      format: 'md',
      fields: [
        { type: 'string', name: 'title', isTitle: true, required: true },
        { type: 'string', name: 'category' },
        { type: 'number', name: 'rank' },
        { type: 'datetime', name: 'date' },
        { type: 'rich-text', name: 'body', isBody: true }
      ]
    }]
  }
}

const POSTS: Array<[string, string, string, number, string]> = [
  ['hello.md', 'Hello world', 'news', 3, '2026-01-10'],
  ['ete.md', 'Été à Paris', 'news', 1, '2026-06-21'],
  ['zebra.md', 'Zebra', 'blog', 2, '2025-12-01'],
  ['emoji.md', '😀 Smile', 'blog', 5, '2026-02-14'],
  ['abc.md', 'abc', 'news', 4, '2026-03-01'],
  ['sous-dossier/nested.md', 'Nested', 'blog', 6, '2024-05-05']
]

function makeContent (): string {
  const root = mkdtempSync(join(tmpdir(), 'dynamodb-level-tina-'))
  for (const [file, title, category, rank, date] of POSTS) {
    const path = join(root, 'content/posts', file)
    mkdirSync(join(path, '..'), { recursive: true })
    writeFileSync(path, `---\ntitle: ${title}\ncategory: ${category}\nrank: ${rank}\ndate: ${date}T00:00:00.000Z\n---\n\nBody of ${title}\n`)
  }
  return root
}

const QUERIES: Array<[string, string, object]> = [
  ['all', 'query { postConnection { totalCount edges { node { title } } } }', {}],
  ['sort by title', 'query { postConnection(sort: "title") { edges { node { title } } } }', {}],
  ['sort by title, last 3', 'query { postConnection(sort: "title", last: 3) { edges { node { title } } } }', {}],
  ['sort by date', 'query { postConnection(sort: "date") { edges { node { title date } } } }', {}],
  ['filter category', 'query { postConnection(filter: { category: { eq: "news" } }) { edges { node { title } } } }', {}],
  ['filter rank range sorted', 'query { postConnection(sort: "rank", filter: { rank: { gt: 1, lte: 5 } }) { edges { node { title rank } } } }', {}],
  ['filter title startsWith', 'query { postConnection(filter: { title: { startsWith: "Z" } }) { edges { node { title } } } }', {}],
  ['pagination', 'query { postConnection(sort: "title", first: 2) { pageInfo { hasNextPage endCursor } edges { node { title } } } }', {}],
  ['single document', 'query { post(relativePath: "ete.md") { title category rank } }', {}]
]

async function scenario (level: any): Promise<{ answers: unknown[], puts: string[] }> {
  const root = makeContent()
  const puts: string[] = []
  const gitProvider = {
    onPut: async (key: string) => { puts.push(key) },
    onDelete: async (key: string) => { puts.push(`delete:${key}`) }
  }
  try {
    const database = createDatabase({ bridge: new FilesystemBridge(root), databaseAdapter: level, gitProvider, namespace: 'test' } as any)
    const { graphQLSchema, tinaSchema, lookup } = await buildSchema(config)
    await database.indexContent({ graphQLSchema, tinaSchema, lookup } as any)

    const answers: unknown[] = []
    for (const [, query, variables] of QUERIES) {
      answers.push(await resolve({ database, query, variables, silenceErrors: false }))
    }

    // A save goes through the index and the git provider.
    answers.push(await resolve({
      database,
      query: 'mutation ($params: PostMutation!) { updatePost(relativePath: "zebra.md", params: $params) { title } }',
      variables: { params: { title: 'Aardvark' } }
    }))
    answers.push(await resolve({ database, query: QUERIES[1][1], variables: {} }))
    return { answers, puts }
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
}

test('TinaCMS on dynamodb-level answers like memory-level', async t => {
  const db = factory({ pageSize: 4 })
  const reference = await scenario(new MemoryLevel({ storeEncoding: 'utf8' }))
  const actual = await scenario(db)

  QUERIES.forEach(([name], i) => {
    t.same(actual.answers[i], reference.answers[i], name)
  })
  t.same(actual.answers.slice(QUERIES.length), reference.answers.slice(QUERIES.length), 'mutation then sorted list')
  t.notOk((actual.answers[0] as any).errors, 'no GraphQL errors')
  t.equal((actual.answers[0] as any).data.postConnection.totalCount, POSTS.length, 'every post indexed')
  t.same(actual.puts, ['content/posts/zebra.md'], 'save reached the git provider')
  await db.close()
})
