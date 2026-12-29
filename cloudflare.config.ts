import { readFileSync } from 'node:fs';
import { URL } from 'node:url';
import { bindings, defineConfig, triggers } from 'cf/config';
import { parse, type ParseError } from 'jsonc-parser';
import type { Config } from './scripts/operator.ts';

// `wrangler.jsonc` stays the deployment template: the Deploy to Cloudflare setup page reads it
// and writes the chosen names, resource IDs, and variables back to it. `cf` reads only this file,
// so it adapts the template. `--mode operator` selects the resolved copy the operator writes.
function read(mode: string | undefined): Config {
  const file = mode === 'operator' ? 'wrangler.operator.json' : 'wrangler.jsonc';
  const errors: ParseError[] = [];
  const config = parse(readFileSync(new URL(file, import.meta.url), 'utf8'), errors, {
    allowTrailingComma: true,
  });
  if (errors.length) throw new Error(`Invalid ${file}`);
  return config;
}

export default defineConfig(({ mode }) => {
  const config = read(mode);
  const database = config.d1_databases[0]!;
  const text = (name: string) => bindings.text(config.vars[name] ?? '');
  // The operator leaves the limit out for a deployment that limits no read.
  const reads = config.ratelimits?.find((limit) => limit.name === 'READS');
  return {
    worker: {
      name: config.name,
      entrypoint: config.main,
      compatibilityDate: config.compatibility_date,
      compatibilityFlags: config.compatibility_flags,
      workersDev: config.workers_dev,
      previewUrls: config.preview_urls,
      // The operator only writes custom-domain routes.
      domains: (config.routes ?? []).map((route) => route.pattern),
      observability: {
        enabled: config.observability.enabled,
        headSamplingRate: config.observability.head_sampling_rate,
      },
      triggers: config.triggers.crons.map((schedule) => triggers.scheduled({ schedule })),
      env: {
        CACHE_REPOSITORY: text('CACHE_REPOSITORY'),
        CACHE_NAMESPACE: text('CACHE_NAMESPACE'),
        CACHE_PROFILE: text('CACHE_PROFILE'),
        CACHE_ANONYMOUS_READS: text('CACHE_ANONYMOUS_READS'),
        DEPLOYMENT_ID: text('DEPLOYMENT_ID'),
        NAMESPACES: text('NAMESPACES'),
        LIMITS: text('LIMITS'),
        GC_BATCH_SIZE: text('GC_BATCH_SIZE'),
        LOG_SAMPLE_RATE: text('LOG_SAMPLE_RATE'),
        INDEX: bindings.d1({ name: database.database_name, id: database.database_id }),
        ARTIFACTS: bindings.r2({ name: config.r2_buckets[0]!.bucket_name }),
        ...(reads
          ? { READS: bindings.rateLimit({ namespace: reads.namespace_id, simple: reads.simple }) }
          : {}),
      },
    },
  };
});
