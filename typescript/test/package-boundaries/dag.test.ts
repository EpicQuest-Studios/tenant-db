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

test("phase-0 portable module skeleton has positive controlplane composition coverage", () => {
  const fixture = join(tmpdir(), `tenant-db-dag-phase0-positive-${process.pid}-${Date.now()}`);
  try {
    writeFixture(fixture, {
      "core/index.ts": "export {};\n",
      "sqlite/index.ts": "export {};\n",
      "postgres/index.ts": "export {};\n",
      "ownership/index.ts": "export {};\n",
      "placement/index.ts": "export {};\n",
      "transfer/index.ts": "export {};\n",
      "routing/index.ts": "import {} from \"../placement/index.js\";\nexport {};\n",
      "reconciler/index.ts": "export {};\n",
      "controlplane/index.ts": "import {} from \"../sqlite/index.js\";\nimport {} from \"../postgres/index.js\";\nimport {} from \"../ownership/index.js\";\nimport {} from \"../placement/index.js\";\nimport {} from \"../transfer/index.js\";\nimport {} from \"../routing/index.js\";\nimport {} from \"../reconciler/index.js\";\nexport {};\n",
    });
    const result = runChecker(fixture);
    assert.equal(result.status, 0, `${result.stdout}\n${result.stderr}`);
    assert.match(result.stdout, /module-dag: ok/);
  } finally {
    rmSync(fixture, { recursive: true, force: true });
  }
});

test("phase-0 portable modules reject reverse control-plane and engine dependencies", () => {
  const fixture = join(tmpdir(), `tenant-db-dag-phase0-negative-${process.pid}-${Date.now()}`);
  try {
    writeFixture(fixture, {
      "core/index.ts": "export {};\n",
      "sqlite/index.ts": "export {};\n",
      "postgres/index.ts": "export {};\n",
      "ownership/index.ts": "export {};\n",
      "placement/index.ts": "import {} from \"../ownership/index.js\";\nexport {};\n",
      "transfer/index.ts": "import {} from \"../postgres/index.js\";\nexport {};\n",
      "routing/index.ts": "import {} from \"../ownership/index.js\";\nexport {};\n",
      "reconciler/index.ts": "import {} from \"../sqlite/index.js\";\nexport {};\n",
    });
    const result = runChecker(fixture);
    assert.notEqual(result.status, 0);
    assert.match(result.stdout, /placement must not depend on ownership/);
    assert.match(result.stdout, /transfer must not depend on postgres/);
    assert.match(result.stdout, /routing must not depend on ownership/);
    assert.match(result.stdout, /reconciler must not depend on sqlite/);
  } finally {
    rmSync(fixture, { recursive: true, force: true });
  }
});
