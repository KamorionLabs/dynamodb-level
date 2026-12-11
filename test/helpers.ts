import { CreateTableCommand, DescribeTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb'
import { MemoryLevel as MemoryLevel3 } from 'memory-level'
import { MemoryLevel as MemoryLevel1 } from 'memory-level-1'
import * as v3 from '../src/index.js'
import * as v1 from '../src/v1.js'
import { tableDefinition } from '../src/core.js'

/** abstract-level major under test: '3' (default entry point) or '1' (dynamodb-level/v1). */
export const api = process.env.LEVEL_API === '1' ? '1' : '3'

/** DynamoDBLevel class of the entry point under test. */
export const DynamoDBLevel: any = api === '1' ? v1.DynamoDBLevel : v3.DynamoDBLevel
/** memory-level built on the same abstract-level major, used as reference. */
export const MemoryLevel: any = api === '1' ? MemoryLevel1 : MemoryLevel3

export const endpoint = process.env.DYNAMODB_ENDPOINT ?? 'http://localhost:8000'
export const tableName = process.env.DYNAMODB_TABLE ?? 'dynamodb-level-test'

export const client = new DynamoDBClient({
  endpoint,
  region: 'eu-central-1',
  credentials: { accessKeyId: 'local', secretAccessKey: 'local' }
})

const run = `${Date.now().toString(36)}`
let counter = 0

export function nextNamespace (label = 'ns'): string {
  return `${run}:${label}:${counter++}`
}

export function factory (options: Record<string, unknown> = {}): any {
  return new DynamoDBLevel({ tableName, namespace: nextNamespace(), client, ...options })
}

/** Value of `key`, or undefined: abstract-level 1 throws LEVEL_NOT_FOUND where 3 yields undefined. */
export async function getOrUndefined (db: any, key: string): Promise<string | undefined> {
  try {
    return await db.get(key)
  } catch (err) {
    if ((err as { code?: string }).code === 'LEVEL_NOT_FOUND') return undefined
    throw err
  }
}

export async function ensureTable (): Promise<void> {
  try {
    await client.send(new DescribeTableCommand({ TableName: tableName }))
  } catch (err) {
    if ((err as Error).name !== 'ResourceNotFoundException') throw err
    await client.send(new CreateTableCommand(tableDefinition(tableName)))
  }
}
