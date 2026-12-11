const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const main = fs.readFileSync('.github/workflows/main.yaml', 'utf8');
const job = name => main.split(`\n  ${name}:\n`)[1].split(/\n  [a-z][a-z0-9-]*:\n/)[0];

// The run script of a step of a job, with the YAML indentation removed.
function script(jobName, stepName) {
  const step = job(jobName).split(`      - name: ${stepName}\n`)[1].split('\n      - ')[0];
  return step.split('        run: |\n')[1].split('\n').map(line => line.slice(10)).join('\n');
}

const digest = char => `sha256:${char.repeat(64)}`;
const SHA = '1'.repeat(40);
const IMAGE = '111111111111.dkr.ecr.us-east-1.amazonaws.com/operator';

// Stand-ins for crane and aws. State lives in files of the stub directory, one
// file per reference, so a test can set the digests that each registry holds.
function fixture(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mirror-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const bin = path.join(dir, 'bin');
  fs.mkdirSync(bin);
  fs.mkdirSync(path.join(dir, 'registry'));
  fs.mkdirSync(path.join(dir, 'ecr'));
  fs.writeFileSync(path.join(bin, 'crane'), `#!/usr/bin/env bash
echo "crane $*" >> "$STUB_DIR/calls"
case "$1" in
  auth) cat > "$STUB_DIR/login-stdin" ;;
  digest)
    f="$STUB_DIR/registry/$(echo "$2" | tr '/:@' '___')"
    [ -f "$f" ] && cat "$f" || { echo "Error: MANIFEST_UNKNOWN: $2" >&2; exit 1; } ;;
  copy)
    src_digest="\${2##*@}"
    if [ -n "\${STUB_COPY_DIGEST:-}" ]; then src_digest="$STUB_COPY_DIGEST"; fi
    echo "$src_digest" > "$STUB_DIR/registry/$(echo "$3" | tr '/:@' '___')" ;;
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
  const key = ref => ref.replace(/[/:@]/g, '_');
  return {
    dir,
    setSource: (ref, d) => fs.writeFileSync(path.join(dir, 'registry', key(ref)), d),
    setEcr: (tag, d) => fs.writeFileSync(path.join(dir, 'ecr', tag), d),
    calls: () => (fs.existsSync(path.join(dir, 'calls')) ? fs.readFileSync(path.join(dir, 'calls'), 'utf8') : ''),
    registry: ref => { const f = path.join(dir, 'registry', key(ref)); return fs.existsSync(f) ? fs.readFileSync(f, 'utf8').trim() : null; },
    run(extra = {}) {
      const summary = path.join(dir, 'summary');
      // The shell can reorder PATH at start-up, so the script puts the stubs first itself.
      const result = spawnSync('bash', ['-c', `export PATH="$STUB_BIN:$PATH"\n${script('mirror-images', 'Mirror the image')}`], {
        encoding: 'utf8',
        env: {
          PATH: process.env.PATH,
          STUB_BIN: bin,
          STUB_DIR: dir,
          RUNNER_TEMP: dir,
          GITHUB_STEP_SUMMARY: summary,
          SOURCE_REPOSITORY: 'Example-Org/Operator-Private',
          SHA,
          IMAGE,
          GH_ACTOR: 'actor',
          GH_TOKEN: 'token-value',
          ...extra,
        },
      });
      result.summary = fs.existsSync(summary) ? fs.readFileSync(summary, 'utf8') : '';
      return result;
    },
  };
}

test('a new image is copied by digest from the lowercase source and verified', t => {
  const f = fixture(t);
  f.setSource(`ghcr.io/example-org/operator-private:${SHA}`, digest('a'));
  const result = f.run();
  assert.equal(result.status, 0, result.stderr);
  assert.match(f.calls(), new RegExp(`crane copy ghcr.io/example-org/operator-private@${digest('a')} ${IMAGE}:${SHA}`));
  assert.equal(f.registry(`${IMAGE}:${SHA}`), digest('a'));
  assert.match(result.summary, new RegExp(`${IMAGE}:${SHA}@${digest('a')}`));
  // The token goes to crane on stdin, never in an argument.
  assert.equal(fs.readFileSync(path.join(f.dir, 'login-stdin'), 'utf8'), 'token-value');
  assert.ok(!f.calls().includes('token-value'));
});

test('the ECR repository name is the image without the registry host', t => {
  const f = fixture(t);
  f.setSource(`ghcr.io/example-org/operator-private:${SHA}`, digest('a'));
  assert.equal(f.run().status, 0);
  assert.match(f.calls(), /aws ecr describe-images --repository-name operator --image-ids imageTag=1{40}/);
});

test('a tag that already has the same digest is skipped without a copy', t => {
  const f = fixture(t);
  f.setSource(`ghcr.io/example-org/operator-private:${SHA}`, digest('a'));
  f.setEcr(SHA, digest('a'));
  const result = f.run();
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /skipping the copy/);
  assert.ok(!f.calls().includes('crane copy'));
});

test('a tag that has another digest fails without overwriting it', t => {
  const f = fixture(t);
  f.setSource(`ghcr.io/example-org/operator-private:${SHA}`, digest('a'));
  f.setEcr(SHA, digest('b'));
  const result = f.run();
  assert.notEqual(result.status, 0);
  assert.match(result.stdout, /exists with digest sha256:b+/);
  assert.ok(!f.calls().includes('crane copy'));
});

test('a registry error other than a missing image fails and does not copy', t => {
  for (const error of ['An error occurred (AccessDeniedException)', 'connection refused', 'Unable to locate credentials']) {
    const f = fixture(t);
    f.setSource(`ghcr.io/example-org/operator-private:${SHA}`, digest('a'));
    const result = f.run({ STUB_ECR_ERROR: error });
    assert.notEqual(result.status, 0, error);
    assert.ok(result.stderr.includes(error), `${error} is not reported: ${result.stderr}`);
    assert.ok(!f.calls().includes('crane copy'), error);
  }
});

test('a missing source image fails before any ECR call', t => {
  const f = fixture(t);
  const result = f.run();
  assert.notEqual(result.status, 0);
  assert.match(result.stdout, /not found/);
  assert.ok(!f.calls().includes('aws '));
});

test('a copy that ends with another digest fails', t => {
  const f = fixture(t);
  f.setSource(`ghcr.io/example-org/operator-private:${SHA}`, digest('a'));
  const result = f.run({ STUB_COPY_DIGEST: digest('c') });
  assert.notEqual(result.status, 0);
  assert.match(result.stdout, /Digest mismatch/);
  assert.equal(result.summary, '');
});

function plan(targets) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'plan-'));
  const output = path.join(dir, 'output');
  fs.writeFileSync(output, '');
  const result = spawnSync('bash', ['-c', script('mirror-plan', 'Validate the targets')], {
    encoding: 'utf8',
    env: { PATH: process.env.PATH, TARGETS: targets, GITHUB_OUTPUT: output },
  });
  const out = fs.readFileSync(output, 'utf8');
  fs.rmSync(dir, { recursive: true, force: true });
  return { ...result, targets: out.startsWith('targets=') ? JSON.parse(out.slice('targets='.length)) : null };
}

const role = account => `arn:aws:iam::${account}:role/push-role`;

test('targets are normalised: the region comes from the image host', () => {
  const result = plan(JSON.stringify([
    { image: IMAGE, role: role('111111111111') },
    { name: 'prod', image: '222222222222.dkr.ecr.eu-west-2.amazonaws.com/team/operator', role: role('222222222222'), environment: 'production' },
  ]));
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(result.targets, [
    { name: 'operator in 111111111111', image: IMAGE, role: role('111111111111'), region: 'us-east-1', environment: '' },
    { name: 'prod', image: '222222222222.dkr.ecr.eu-west-2.amazonaws.com/team/operator', role: role('222222222222'), region: 'eu-west-2', environment: 'production' },
  ]);
});

test('invalid target lists are rejected', () => {
  const good = { image: IMAGE, role: role('111111111111') };
  for (const bad of [
    '', 'not json', '{}', '[]', '[1]', '[{}]',
    JSON.stringify([{ ...good, image: 'ghcr.io/example/operator' }]),
    JSON.stringify([{ ...good, image: `${IMAGE}:tag` }]),
    JSON.stringify([{ ...good, image: `${IMAGE};id` }]),
    JSON.stringify([{ ...good, role: 'arn:aws:iam::111111111111:user/someone' }]),
    JSON.stringify([{ ...good, role: 'role' }]),
    JSON.stringify([{ ...good, name: 'a\nb' }]),
    JSON.stringify([{ ...good, name: '$(id)' }]),
    JSON.stringify([{ ...good, environment: 'a b' }]),
    JSON.stringify([{ ...good, environment: 1 }]),
    JSON.stringify([good, good]),
  ]) {
    const result = plan(bad);
    assert.notEqual(result.status, 0, `accepted: ${bad}`);
    assert.equal(result.targets, null, `wrote output for: ${bad}`);
  }
});

test('the mirroring jobs stay off by default and keep a narrow trust boundary', () => {
  const planJob = job('mirror-plan');
  const mirror = job('mirror-images');
  assert.match(planJob, /^    needs: run$/m);
  assert.match(planJob, /^    if: vars\.IMAGE_MIRROR_TARGETS != ''$/m);
  assert.match(planJob, /^    permissions: \{\}$/m);
  assert.match(mirror, /^    needs: \[run, mirror-plan\]$/m);
  // Only the job that holds the AWS role can request an OIDC token, and it can only read packages.
  assert.match(mirror, /^    permissions:\n      packages: read\n      id-token: write\n    strategy:/m);
  assert.doesNotMatch(mirror, /actions\/checkout|secrets\./);
  assert.match(mirror, /^        target: \$\{\{ fromJSON\(needs\.mirror-plan\.outputs\.targets\) \}\}$/m);
  assert.equal([...main.matchAll(/id-token: write/g)].length >= 2, true);
  // The matrix values reach scripts only through env, never inside run blocks.
  for (const name of ['mirror-plan', 'mirror-images']) {
    for (const run of job(name).matchAll(/run: \|\n((?:          .*\n?)+)/g)) {
      assert.doesNotMatch(run[1], /\$\{\{/, `${name} interpolates an expression in a run block`);
    }
  }
});
