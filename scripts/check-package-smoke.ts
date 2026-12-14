import { execFileSync } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

/**
 * Load the PACKED package the way a consumer does, and check the entry points work.
 *
 * The other two gates never execute the root entry: `check:declarations` only
 * type-checks, and `check:bundle` bundles the workflow subpath. A tarball whose
 * `dist/index.js` throws on import passed both of them — measured, by poisoning one.
 *
 * Both module systems, because the package is CommonJS and half the ecosystem is
 * not: `require()` and `import()` resolve through different `exports` conditions,
 * and a broken one is invisible from the other side.
 *
 * Several consumers: one that lets npm pick the newest `@temporalio/*` peers, and one
 * per supported minor that pins every peer to the version its range starts at
 * (`~1.26.0 || ~1.27.0`: 1.26.0, then 1.27.0). Without the pinned ones, narrowing a
 * peer range to the newest minor passed every check while a consumer on the older
 * one got `ERESOLVE`.
 */
const CJS = `
const assert = require('node:assert/strict');
const pkg = require('@xmemory/temporal');
assert.equal(typeof pkg.XmemoryPlugin, 'function', 'XmemoryPlugin is not exported');
assert.equal(typeof pkg.TYPE_WRITE_TIMEOUT, 'string', 'the failure types are not exported');
// Constructing it touches the config path without needing a backend or a key.
assert.equal(new pkg.XmemoryPlugin({ instanceId: 'inst-1' }).name, 'xmemory');
console.log('  require("@xmemory/temporal"): ok');
`;

const ESM = `
import assert from 'node:assert/strict';
const pkg = await import('@xmemory/temporal');
assert.equal(typeof pkg.XmemoryPlugin, 'function', 'XmemoryPlugin is not exported');
assert.equal(typeof pkg.TYPE_WRITE_TIMEOUT, 'string', 'the failure types are not exported');
assert.equal(new pkg.XmemoryPlugin({ instanceId: 'inst-1' }).name, 'xmemory');
console.log('  import("@xmemory/temporal"): ok');
`;

/** The version each alternative of the peer ranges starts at, lowest first. */
function peerFloors(ranges: string[]): string[] {
  const floors = new Set<string>();
  for (const range of ranges) {
    for (const part of range.split('||')) {
      const match = /^[~^]?(\d+\.\d+\.\d+)$/.exec(part.trim());
      if (!match) throw new Error(`no floor version in the peer range "${range}"`);
      floors.add(match[1]);
    }
  }
  return [...floors].sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
}

async function main(): Promise<void> {
  const root = process.cwd();
  const dir = await mkdtemp(join(tmpdir(), 'xmemory-smoke-'));
  try {
    const given = process.env.XMEMORY_TARBALL;
    const tarball = given
      ? resolve(given)
      : join(
          dir,
          execFileSync('npm', ['pack', '--silent', '--pack-destination', dir], {
            encoding: 'utf8',
            cwd: root,
          }).trim(),
        );
    if (given) console.log(`using the prebuilt tarball ${tarball}`);

    const manifest = JSON.parse(await readFile(join(root, 'package.json'), 'utf8')) as {
      peerDependencies?: Record<string, string>;
    };
    const temporal = Object.entries(manifest.peerDependencies ?? {}).filter(([name]) => name.startsWith('@temporalio/'));
    const consumers = [
      { label: 'the newest matching @temporalio/* peers', pins: {} },
      ...peerFloors(temporal.map(([, range]) => range)).map((version) => ({
        label: `every @temporalio/* peer pinned to ${version}`,
        pins: Object.fromEntries(temporal.map(([name]) => [name, version])),
      })),
    ];

    for (const consumer of consumers) {
      console.log(`consumer with ${consumer.label}:`);
      const at = await mkdtemp(join(dir, 'consumer-'));
      await writeFile(
        join(at, 'package.json'),
        JSON.stringify({
          name: 'smoke-probe',
          private: true,
          dependencies: { '@xmemory/temporal': `file:${tarball}`, ...consumer.pins },
        }),
      );
      execFileSync('npm', ['install', '--omit=dev', '--ignore-scripts', '--no-audit', '--no-fund', '--silent'], {
        cwd: at,
        stdio: 'inherit',
      });
      await writeFile(join(at, 'probe.cjs'), CJS);
      await writeFile(join(at, 'probe.mjs'), ESM);

      for (const probe of ['probe.cjs', 'probe.mjs']) {
        execFileSync(process.execPath, [join(at, probe)], { cwd: at, stdio: 'inherit' });
      }
    }
    console.log(`package smoke: ok (both module systems, packed artifact, ${consumers.length} consumers)`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

main().catch((err: unknown) => {
  console.error('package smoke FAILED:', err instanceof Error ? err.message : err);
  process.exit(1);
});
