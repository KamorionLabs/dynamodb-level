import { CreateTableCommand, DescribeTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb'
import { DynamoDBLevel, tableDefinition, type DynamoDBLevelOptions } from '../src/index.js'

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

export function factory (options: Partial<DynamoDBLevelOptions> = {}): DynamoDBLevel {
  return new DynamoDBLevel({ tableName, namespace: nextNamespace(), client, ...options })
}

export async function ensureTable (): Promise<void> {
  try {
    await client.send(new DescribeTableCommand({ TableName: tableName }))
  } catch (err) {
    if ((err as Error).name !== 'ResourceNotFoundException') throw err
    await client.send(new CreateTableCommand(tableDefinition(tableName)))
  }
}
