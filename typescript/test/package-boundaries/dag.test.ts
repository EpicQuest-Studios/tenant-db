import assert from "node:assert/strict";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
import test from "node:test";

const compiledTestDirectory = dirname(fileURLToPath(import.meta.url));
const repositoryRoot = resolve(compiledTestDirectory, "../../../../");
const checkerPath = resolve(repositoryRoot, "scripts/check-module-dag.mjs");

function runChecker(root: string) {
  return spawnSync(process.execPath, [checkerPath, "--root", root], {
    cwd: repositoryRoot,
    encoding: "utf8",
  });
}

function writeFixture(root: string, files: Record<string, string>) {
  for (const [name, contents] of Object.entries(files)) {
    const path = join(root, "typescript/src", name);
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, contents);
  }
}

test("TDB-CORE0-BOUNDARY-001 module DAG checker passes the real package and fails a deliberate ownership->sqlite import", () => {
  const real = runChecker(repositoryRoot);
  assert.equal(real.status, 0, `${real.stdout}\n${real.stderr}`);
  assert.match(real.stdout, /module-dag: ok/);
  const wrapper = spawnSync(process.execPath, [resolve(repositoryRoot, "scripts/check-boundaries.mjs")], {
    cwd: repositoryRoot,
    encoding: "utf8",
  });
  assert.equal(wrapper.status, 0, `${wrapper.stdout}\n${wrapper.stderr}`);
  assert.match(wrapper.stdout, /module-dag: ok/);

  const fixture = join(tmpdir(), `tenant-db-dag-illegal-${process.pid}-${Date.now()}`);
  try {
    writeFixture(fixture, {
      "core/index.ts": "export {};\n",
      "sqlite/index.ts": "export {};\n",
      "ownership/index.ts": "import {} from \"../sqlite/index.js\";\nexport {};\n",
    });
    const result = runChecker(fixture);
    assert.notEqual(result.status, 0);
    assert.match(result.stdout, /illegal-module-direction/);
    assert.match(result.stdout, /ownership must not depend on sqlite/);
  } finally {
    rmSync(fixture, { recursive: true, force: true });
  }
});

test("TDB-CORE0-BOUNDARY-002 checker fails deliberately injected Kubernetes and driver leaks in portable modules", () => {
  const fixture = join(tmpdir(), `tenant-db-dag-leaks-${process.pid}-${Date.now()}`);
  try {
    writeFixture(fixture, {
      "core/index.ts": "import \"@kubernetes/client-node\";\nexport {};\n",
      "ownership/index.ts": "import \"better-sqlite3\";\nexport {};\n",
      "routing/index.ts": "import \"pg\";\nexport {};\n",
    });
    const result = runChecker(fixture);
    assert.notEqual(result.status, 0);
    assert.match(result.stdout, /platform-leak/);
    assert.match(result.stdout, /driver-leak/);
    assert.match(result.stdout, /@kubernetes\/client-node|better-sqlite3|pg/);
  } finally {
    rmSync(fixture, { recursive: true, force: true });
  }
});

test("module DAG checker detects cycles independent of the allow-list", () => {
  const fixture = join(tmpdir(), `tenant-db-dag-cycle-${process.pid}-${Date.now()}`);
  try {
    writeFixture(fixture, {
      "core/index.ts": "import {} from \"../ownership/index.js\";\nexport {};\n",
      "ownership/index.ts": "import {} from \"../core/index.js\";\nexport {};\n",
    });
    const result = runChecker(fixture);
    assert.notEqual(result.status, 0);
    assert.match(result.stdout, /illegal-module-direction|module-cycle/);
  } finally {
    rmSync(fixture, { recursive: true, force: true });
  }
});
