import fs from 'node:fs/promises';
import path from 'node:path';
import pg from 'pg';

const { Pool } = pg;

export type DbClient = pg.PoolClient;
export type Db = {
  pool: pg.Pool;
  query: <T extends pg.QueryResultRow = pg.QueryResultRow>(
    text: string,
    params?: unknown[],
  ) => Promise<pg.QueryResult<T>>;
  withTx: <T>(fn: (client: pg.PoolClient) => Promise<T>) => Promise<T>;
  runSchema: (schemaPath?: string) => Promise<void>;
  close: () => Promise<void>;
};

export function createDb(connectionString: string): Db {
  const pool = new Pool({
    connectionString,
    max: 25,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });

  async function withTx<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async function runSchema(schemaPath = path.resolve(process.cwd(), 'schema.sql')) {
    const sql = await fs.readFile(schemaPath, 'utf8');
    await pool.query(sql);
  }

  return {
    pool,
    query: (text, params) => pool.query(text, params),
    withTx,
    runSchema,
    close: () => pool.end(),
  };
}
