import { expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { z } from 'zod';

const root = resolve(import.meta.dir, '..');
const text = (path: string) => readFileSync(resolve(root, path), 'utf8');

/**
 * Hosted certification is optional, so its workflow runs only when
 * someone dispatches it, the distribution document says exactly that, and the README shows no badge
 * whose colour would depend on a run nobody was required to start.
 */
test('hosted certification is manually dispatched and documented as optional', () => {
  const workflow = z
    .object({ on: z.record(z.string(), z.unknown()) })
    .parse(Bun.YAML.parse(text('.github/workflows/verify.yml')));
  expect(Object.keys(workflow.on)).toEqual(['workflow_dispatch']);
  expect(text('AGENTS.md')).toContain('Hosted certification is optional.');
  expect(text('docs/architecture/distribution.md').replace(/\s+/g, ' ')).toContain(
    'optional manually dispatched hosted workflow',
  );
  expect(text('README.md')).not.toMatch(/actions\/workflows\/[^)"]*badge/);
});

const StringFields = z.record(z.string(), z.string());
const StepSchema = z.looseObject({
  id: z.string().optional(),
  uses: z.string().optional(),
  run: z.string().optional(),
  if: z.string().optional(),
  with: z.record(z.string(), z.unknown()).optional(),
});
const JobSchema = z.looseObject({
  if: z.string().optional(),
  needs: z.string().optional(),
  environment: z.string().optional(),
  permissions: StringFields,
  steps: z.array(StepSchema),
  outputs: StringFields.optional(),
});

test('only the publishing job gets OIDC and it reads the sealed candidate selected for that tag', () => {
  const workflow = z
    .object({
      on: z.record(
        z.string(),
        z.object({ inputs: z.record(z.string(), z.object({ required: z.boolean() })) }),
      ),
      jobs: z.object({ candidate: JobSchema, publish: JobSchema }),
    })
    .parse(Bun.YAML.parse(text('.github/workflows/release.yml')));
  expect(Object.keys(workflow.on)).toEqual(['workflow_dispatch']);
  expect(workflow.on.workflow_dispatch?.inputs.manifest_sha256?.required).toBe(true);
  const { candidate, publish } = workflow.jobs;
  expect(candidate.if).toBe("startsWith(github.ref, 'refs/tags/v')");
  expect(candidate.permissions).toEqual({ contents: 'write' });
  expect(candidate.steps.some((step) => step.uses?.startsWith('actions/checkout@'))).toBe(
    false,
  );
  expect(candidate.outputs?.artifact_id).toMatch(
    /^\$\{\{ steps\.upload\.outputs\.artifact-id \}\}$/,
  );
  expect(publish.needs).toBe('candidate');
  expect(publish.environment).toBe('npm-production');
  expect(publish.permissions).toEqual({ contents: 'read', 'id-token': 'write' });
  const download = publish.steps.find((step) =>
    step.uses?.startsWith('actions/download-artifact@'),
  );
  expect(download?.with?.['artifact-ids']).toMatch(
    /^\$\{\{ needs\.candidate\.outputs\.artifact_id \}\}$/,
  );
  expect(publish.steps.at(-1)?.run).toBe(
    'bun scripts/npm-release.ts "$RUNNER_TEMP/release" --publish',
  );
  expect(text('AGENTS.md').replace(/\s+/g, ' ')).toContain(
    'published only by the tagged trusted GitHub Actions release workflow',
  );
});
