import { query, runOperator, type Config, type OperatorIO } from '../operator.ts';

// The objects of the deployment's bucket, through the authenticated Cloudflare API.
export interface Objects {
  list(): Promise<string[]>;
  delete(key: string): Promise<void>;
}

// The name of a deployment that belongs to one pull request: `<prefix>-pr<number>`. Shared staging
// and production have other names, and nothing here removes them.
const OWN = /-pr[1-9][0-9]{0,6}$/;

// Remove the Worker, the database and the bucket that a pull request's run deployed for itself.
// - The bucket is emptied first. R2 refuses to delete a bucket that holds objects, and the
//   lifecycle rule that teardown installs takes a day.
// - Before the objects go, `note` hears how many of them no row names. D1 alone tells cleanup
//   what to delete, so such an object would stay in a deployment that lives on. Rows that can't
//   be read leave the objects uncompared, and the objects still go.
// - The rows are read before the bucket is listed. Cron still runs, and deletes an entry's object
//   and its row together: read the other way round, the object would be listed without a row.
// - Teardown runs whatever happened before it. When the bucket could not be emptied, the Worker
//   and the database still go, the bucket keeps teardown's rule, and the call fails so that the
//   run says something is left.
export async function removeDeployment(
  config: Config,
  io: OperatorIO,
  objects: Objects,
  note: (line: string) => void,
): Promise<void> {
  if (
    !OWN.test(config.name) ||
    config.r2_buckets[0]?.bucket_name !== config.name ||
    config.d1_databases[0]?.database_name !== config.name
  )
    throw new Error("Only a pull request's own deployment can be removed");
  let failure: unknown;
  try {
    const named = await query(
      io,
      config,
      `SELECT object FROM uploads UNION SELECT value_object FROM entries
      UNION SELECT object FROM blobs UNION SELECT object FROM garbage`,
    ).then(
      (rows) => new Set(rows.map((row) => String(row['object']))),
      () => undefined,
    );
    const held = await objects.list();
    if (held.length) {
      if (named) {
        const stray = held.filter((key) => !named.has(key));
        note(
          stray.length
            ? `R2 held ${held.length} objects, and no row named ${stray.length} of them.`
            : `R2 held ${held.length} objects, and a row named each of them.`,
        );
        for (const key of stray.slice(0, 20)) note(`- \`${key}\``);
      } else note(`R2 held ${held.length} objects. The rows could not be read to compare them.`);
      for (const key of held) await objects.delete(key);
    }
  } catch (error) {
    failure = error;
    note(`The bucket could not be emptied: ${error instanceof Error ? error.message : 'unknown'}`);
  }
  try {
    await runOperator(['teardown', '--confirm', config.name], io);
    note(`Removed the Worker, the database and the bucket \`${config.name}\`.`);
  } catch (error) {
    note(`Teardown stopped: ${error instanceof Error ? error.message : 'unknown'}`);
    throw error;
  }
  if (failure) throw failure;
}
