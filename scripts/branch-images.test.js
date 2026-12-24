const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const workflow = fs.readFileSync('.github/workflows/branch-images.yaml', 'utf8');
const job = name => workflow.split(`\n  ${name}:\n`)[1].split(/\n  [a-z][a-z0-9-]*:\n/)[0];

// The run script of a step of a job, with the YAML indentation removed. The
// block ends at the first line that is not indented as part of it, for
// example a comment before the next job.
function script(jobName, stepName) {
  const step = job(jobName).split(`      - name: ${stepName}\n`)[1].split('\n      - ')[0];
  const lines = step.split('        run: |\n')[1].split('\n');
  const end = lines.findIndex(line => line !== '' && !line.startsWith('          '));
  return (end === -1 ? lines : lines.slice(0, end)).map(line => line.slice(10)).join('\n');
}

const digest = char => `sha256:${char.repeat(64)}`;
const SHA = '1'.repeat(40);
const IMAGE = '111111111111.dkr.ecr.us-east-1.amazonaws.com/operator';

// Stand-ins for crane and aws, and an OCI archive like the one the build job
// uploads. ECR state lives in files of the stub directory.
function fixture(t, { manifests = [digest('a')] } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'branch-image-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const bin = path.join(dir, 'bin');
  fs.mkdirSync(bin);
  fs.mkdirSync(path.join(dir, 'ecr'));
  const layout = path.join(dir, 'layout');
  fs.mkdirSync(layout);
  fs.writeFileSync(path.join(layout, 'oci-layout'), '{"imageLayoutVersion":"1.0.0"}');
  fs.writeFileSync(path.join(layout, 'index.json'), JSON.stringify({
    schemaVersion: 2,
    manifests: manifests.map(d => ({ mediaType: 'application/vnd.oci.image.index.v1+json', digest: d, size: 1 })),
  }));
  const archive = path.join(dir, 'operator.tar');
  assert.equal(spawnSync('tar', ['-cf', archive, '-C', layout, '.']).status, 0);
  fs.writeFileSync(path.join(bin, 'crane'), `#!/usr/bin/env bash
echo "crane $*" >> "$STUB_DIR/calls"
case "$1" in
  push)
    pushed=$(jq -r '.manifests[0].digest' "$2/index.json")
    if [ -n "\${STUB_PUSH_DIGEST:-}" ]; then pushed="$STUB_PUSH_DIGEST"; fi
    echo "$pushed" > "$STUB_DIR/pushed" ;;
  digest) cat "$STUB_DIR/pushed" ;;
esac
`, { mode: 0o755 });
  fs.writeFileSync(path.join(bin, 'aws'), `#!/usr/bin/env bash
echo "aws $*" >> "$STUB_DIR/calls"
tag=""; for a in "$@"; do case "$a" in imageTag=*) tag="\${a#imageTag=}";; esac; done
if [ -n "\${STUB_ECR_ERROR:-}" ]; then echo "$STUB_ECR_ERROR" >&2; exit 254; fi
if [ -f "$STUB_DIR/ecr/$tag" ]; then cat "$STUB_DIR/ecr/$tag"; exit 0; fi
echo "An error occurred (ImageNotFoundException) when calling the DescribeImages operation" >&2
exit 254
`, { mode: 0o755 });
  return {
    dir,
    setEcr: (tag, d) => fs.writeFileSync(path.join(dir, 'ecr', tag), d),
    calls: () => (fs.existsSync(path.join(dir, 'calls')) ? fs.readFileSync(path.join(dir, 'calls'), 'utf8') : ''),
    run(extra = {}) {
      const summary = path.join(dir, 'summary');
      const runnerTemp = path.join(dir, 'runner');
      fs.mkdirSync(runnerTemp, { recursive: true });
      // The shell can reorder PATH at start-up, so the script puts the stubs first itself.
      const result = spawnSync('bash', ['-c', `export PATH="$STUB_BIN:$PATH"\n${script('branch-push', 'Push the image')}`], {
        encoding: 'utf8',
        env: {
          PATH: process.env.PATH,
          STUB_BIN: bin,
          STUB_DIR: dir,
          RUNNER_TEMP: runnerTemp,
          GITHUB_STEP_SUMMARY: summary,
          ARCHIVE: archive,
          SHA,
          BRANCH: 'feature/x',
          IMAGE,
          ...extra,
        },
      });
      result.summary = fs.existsSync(summary) ? fs.readFileSync(summary, 'utf8') : '';
      return result;
    },
  };
}

test('a new branch image is pushed under the commit SHA and verified', t => {
  const f = fixture(t);
  const result = f.run();
  assert.equal(result.status, 0, result.stderr);
  // Without --index, crane pushes the multi-platform index of the layout as it is.
  assert.match(f.calls(), new RegExp(`crane push \\S+/oci-layout ${IMAGE}:${SHA}`));
  assert.doesNotMatch(f.calls(), /--index/);
  assert.match(f.calls(), /aws ecr describe-images --repository-name operator --image-ids imageTag=1{40}/);
  assert.match(result.summary, new RegExp(`${IMAGE}:${SHA}@${digest('a')}`));
  assert.match(result.summary, /feature\/x/);
});

test('a tag with the same digest is kept without a push', t => {
  const f = fixture(t);
  f.setEcr(SHA, digest('a'));
  const result = f.run();
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /skipping the push/);
  assert.ok(!f.calls().includes('crane push'));
});

test('a tag with another digest is kept with a warning, not overwritten', t => {
  const f = fixture(t);
  f.setEcr(SHA, digest('b'));
  const result = f.run();
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /::warning::.*exists with digest sha256:b+/);
  assert.ok(!f.calls().includes('crane push'));
});

test('a registry error other than a missing image fails and does not push', t => {
  for (const error of ['An error occurred (AccessDeniedException)', 'Unable to locate credentials']) {
    const f = fixture(t);
    const result = f.run({ STUB_ECR_ERROR: error });
    assert.notEqual(result.status, 0, error);
    assert.ok(result.stderr.includes(error), `${error} is not reported: ${result.stderr}`);
    assert.ok(!f.calls().includes('crane push'), error);
  }
});

test('an archive without exactly one image index fails before any registry call', t => {
  for (const manifests of [[], [digest('a'), digest('b')]]) {
    const f = fixture(t, { manifests });
    const result = f.run();
    assert.notEqual(result.status, 0, `accepted ${manifests.length} manifests`);
    assert.equal(f.calls(), '');
  }
});

test('a push that ends with another digest fails', t => {
  const f = fixture(t);
  const result = f.run({ STUB_PUSH_DIGEST: digest('c') });
  assert.notEqual(result.status, 0);
  assert.match(result.stdout, /Digest mismatch/);
  assert.equal(result.summary, '');
});

function plan(targets) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'branch-plan-'));
  const output = path.join(dir, 'output');
  fs.writeFileSync(output, '');
  const result = spawnSync('bash', ['-c', script('branch-plan', 'Validate the targets')], {
    encoding: 'utf8',
    env: { PATH: process.env.PATH, TARGETS: targets, GITHUB_OUTPUT: output },
  });
  const out = fs.readFileSync(output, 'utf8');
  fs.rmSync(dir, { recursive: true, force: true });
  return { ...result, targets: out.startsWith('targets=') ? JSON.parse(out.slice('targets='.length)) : null };
}

const role = account => `arn:aws:iam::${account}:role/push-role`;

test('branch targets are normalised: the region comes from the image host', () => {
  const result = plan(JSON.stringify([
    { name: 'dev', image: IMAGE, role: role('111111111111') },
  ]));
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(result.targets, [
    { name: 'dev', image: IMAGE, role: role('111111111111'), region: 'us-east-1', environment: '' },
  ]);
});

test('invalid branch target lists are rejected', () => {
  const good = { image: IMAGE, role: role('111111111111') };
  for (const bad of [
    '', 'not json', '{}', '[]', '[{}]',
    JSON.stringify([{ ...good, image: 'ghcr.io/example/operator' }]),
    JSON.stringify([{ ...good, image: `${IMAGE}:tag` }]),
    JSON.stringify([{ ...good, role: 'arn:aws:iam::111111111111:user/someone' }]),
    JSON.stringify([{ ...good, name: '$(id)' }]),
    JSON.stringify([{ ...good, environment: 'a b' }]),
    JSON.stringify([good, good]),
  ]) {
    const result = plan(bad);
    assert.notEqual(result.status, 0, `accepted: ${bad}`);
    assert.equal(result.targets, null, `wrote output for: ${bad}`);
  }
});

test('branch images stay off by default, skip main and keep a narrow trust boundary', () => {
  assert.match(workflow, /^on:\n  push:\n    branches-ignore:\n      - main\n/m);
  assert.match(workflow, /^permissions: \{\}$/m);
  const planJob = job('branch-plan');
  const build = job('branch-build');
  const push = job('branch-push');
  assert.match(planJob, /^    if: vars\.BRANCH_IMAGE_TARGETS != ''$/m);
  assert.match(planJob, /^    permissions: \{\}$/m);
  // The build runs repository code, so it has no OIDC token and no secrets.
  assert.match(build, /^    needs: branch-plan$/m);
  assert.match(build, /^    permissions:\n      contents: read\n    steps:/m);
  assert.doesNotMatch(build, /id-token|secrets\./);
  // Only the push job can request an OIDC token, and it runs no repository code.
  assert.match(push, /^    needs: \[branch-plan, branch-build\]$/m);
  assert.match(push, /^    permissions:\n      id-token: write\n    strategy:/m);
  assert.doesNotMatch(push, /actions\/checkout|secrets\./);
  assert.match(push, /^        target: \$\{\{ fromJSON\(needs\.branch-plan\.outputs\.targets\) \}\}$/m);
  assert.equal([...workflow.matchAll(/id-token: write/g)].length, 1);
  // Values reach scripts only through env, never inside run blocks.
  for (const name of ['branch-plan', 'branch-build', 'branch-push']) {
    for (const run of job(name).matchAll(/run: \|\n((?:          .*\n?)+)/g)) {
      assert.doesNotMatch(run[1], /\$\{\{/, `${name} interpolates an expression in a run block`);
    }
  }
});
