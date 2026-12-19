// Temporary. Removes the one-off deployment that verifies pull request 111 on Cloudflare, and
// reports what real D1 and R2 hold first. The commit that restores the workflow deletes this file.
import { appendFile } from 'node:fs/promises';
import { ApiError, operatorIO, runOperator, type Config } from '../operator.ts';

const account = process.env['CLOUDFLARE_ACCOUNT_ID'];
const token = process.env['CLOUDFLARE_API_TOKEN'];
const lines: string[] = [];
function note(line: string): void {
  console.log(line);
  lines.push(line);
}

interface Statement {
  results: Record<string, unknown>[];
  meta: { rows_read: number; rows_written: number };
}
async function sql(config: Config, text: string): Promise<Statement> {
  const result = (await operatorIO.api(
    `/d1/database/${config.d1_databases[0]!.database_id}/query`,
    'POST',
    { sql: text, params: [] },
  )) as Statement[];
  return result[0]!;
}

// The rows real D1 counts for the statements whose cost the RFC states from local workerd.
async function probe(config: Config): Promise<void> {
  const upload = (id: string, bytes: number) =>
    `INSERT INTO uploads (upload_id, scope_id, policy_version, token_exp, lease_until, value_object, blob_object, charged_bytes)
    VALUES ('${id}', 'other', 1, 0, 0, 'v2_/other/${id}/value', 'v2_/other/${id}/blob', ${bytes})`;
  // The third item is what local workerd counts for the statement: rows written, rows read.
  const statements: [string, string, string][] = [
    ['insert an upload that reserves nothing', upload('probe-0', 0), '1 / 0'],
    ['insert an upload that reserves 100000 bytes', upload('probe-1', 100000), '2 / 1'],
    [
      'insert an entry',
      `INSERT INTO entries (scope_id, key, seq, value_object, value_size, blob, used_at)
      VALUES ('other', x'70726f6265', 1, 'v2_/other/probe-0/value', 10, NULL, unixepoch())`,
      '3 / 1',
    ],
    [
      'delete the upload that reserved nothing',
      `DELETE FROM uploads WHERE upload_id = 'probe-0'`,
      '1 / 1',
    ],
    [
      'delete the upload that reserved bytes',
      `DELETE FROM uploads WHERE upload_id = 'probe-1'`,
      '2 / 2',
    ],
    [
      'delete the entry',
      `DELETE FROM entries WHERE scope_id = 'other' AND key = x'70726f6265'`,
      '3 / 4',
    ],
    [
      'delete its garbage row',
      `DELETE FROM garbage WHERE object = 'v2_/other/probe-0/value'`,
      '1 / 1',
    ],
  ];
  note('| Statement | real D1: written / read | local workerd: written / read |');
  note('| --- | --- | --- |');
  for (const [name, text, local] of statements) {
    const { meta } = await sql(config, text);
    const real = `${meta.rows_written} / ${meta.rows_read}`;
    note(`| ${name} | ${real} | ${local}${real === local ? '' : ' (differs)'} |`);
  }
}

async function r2(path: string, method: string): Promise<Response> {
  return fetch(`https://api.cloudflare.com/client/v4/accounts/${account}${path}`, {
    method,
    headers: { Authorization: `Bearer ${token}` },
    redirect: 'error',
    signal: AbortSignal.timeout(60000),
  });
}

async function objects(bucket: string): Promise<string[]> {
  const keys: string[] = [];
  const seen = new Set<string>();
  let cursor: string | undefined;
  // The deployment holds a few dozen objects, so one page. A cursor is followed while it is new.
  do {
    if (cursor) seen.add(cursor);
    const query = new URLSearchParams({ per_page: '1000', ...(cursor ? { cursor } : {}) });
    const response = await r2(`/r2/buckets/${bucket}/objects?${query.toString()}`, 'GET');
    if (!response.ok) throw new ApiError(response.status);
    const page = (await response.json()) as {
      result?: { key?: unknown }[];
      result_info?: { cursor?: unknown };
    };
    const found = (page.result ?? []).flatMap((object) =>
      typeof object.key === 'string' ? [object.key] : [],
    );
    keys.push(...found);
    const next = page.result_info?.cursor;
    cursor = found.length && typeof next === 'string' && next && !seen.has(next) ? next : undefined;
  } while (cursor && seen.size < 50);
  return keys;
}

async function main(): Promise<void> {
  if (!account || !token) throw new Error('Cloudflare credentials are required');
  const config = await operatorIO.readConfig();
  const bucket = config.r2_buckets[0]!.bucket_name;
  if (!/^vp-cache-pr111-(push|pr)-ci-staging$/.test(config.name) || bucket !== config.name)
    throw new Error('This script removes the one-off deployment only');

  try {
    await probe(config);
  } catch (error) {
    note(`The row probe failed: ${error instanceof Error ? error.message : 'unknown'}`);
  }

  // Every object in the bucket should be named by a row: D1 alone tells cleanup what to delete.
  try {
    const held = await objects(bucket);
    const named = new Set(
      (
        await sql(
          config,
          `SELECT value_object AS object FROM uploads UNION SELECT blob_object FROM uploads
          UNION SELECT value_object FROM entries UNION SELECT object FROM blobs
          UNION SELECT object FROM garbage`,
        )
      ).results.map((row) => String(row['object'])),
    );
    const stray = held.filter((key) => !named.has(key));
    note('');
    note(
      `R2 holds ${held.length} objects, D1 names ${named.size}, and ${stray.length} are named by no row.`,
    );
    for (const key of stray.slice(0, 20)) note(`- stray: \`${key}\``);
    const counts = await sql(
      config,
      `SELECT (SELECT count(*) FROM entries) AS entries, (SELECT count(*) FROM blobs) AS blobs,
        (SELECT count(*) FROM uploads) AS uploads, (SELECT count(*) FROM garbage) AS garbage,
        (SELECT sum(charged_bytes) FROM scopes) AS charged_bytes,
        (SELECT sum(entry_count) FROM scopes) AS entry_count`,
    );
    note(`Rows before teardown: \`${JSON.stringify(counts.results[0])}\``);
    // A bucket that holds objects can't be deleted, and the lifecycle rule takes a day.
    for (const key of held) {
      const response = await r2(
        `/r2/buckets/${bucket}/objects/${key.split('/').map(encodeURIComponent).join('/')}`,
        'DELETE',
      );
      await response.body?.cancel();
      if (!response.ok && response.status !== 404) throw new ApiError(response.status);
    }
    note(`Deleted ${held.length} objects.`);
  } catch (error) {
    note(`Emptying the bucket failed: ${error instanceof Error ? error.message : 'unknown'}`);
  }

  try {
    await runOperator(['teardown', '--confirm', config.name], operatorIO);
    note(`Teardown removed the Worker, the database and the bucket \`${bucket}\`.`);
  } catch (error) {
    note(`Teardown stopped: ${error instanceof Error ? error.message : 'unknown'}`);
    process.exitCode = 1;
  }
}

try {
  await main();
} catch (error) {
  note(
    `Removing the one-off deployment failed: ${error instanceof Error ? error.message : 'unknown'}`,
  );
  process.exitCode = 1;
} finally {
  if (process.env['GITHUB_STEP_SUMMARY'])
    await appendFile(
      process.env['GITHUB_STEP_SUMMARY'],
      `### One-off deployment: real D1 rows and teardown\n\n${lines.join('\n')}\n`,
    );
}
