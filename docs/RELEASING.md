# Release procedure

This repository uses one synchronized version for the TypeScript npm package and the Go module. The examples below use `0.2.0-alpha.0`; substitute the release version being prepared.

Release tags:

- `v0.2.0-alpha.0` — primary release tag used by the release workflow and GitHub Release;
- `go/v0.2.0-alpha.0` — Go submodule tag required by Go's module resolution for `github.com/EpicQuest-Studios/tenant-db/go`.

Both tags must be annotated or lightweight tags pointing at the exact same commit. Do not move or reuse tags. For Go major versions 0 and 1 the module path remains `github.com/EpicQuest-Studios/tenant-db/go`; if a future `v2` ever occurs, the module path must first become `github.com/EpicQuest-Studios/tenant-db/go/v2` in `go/go.mod`.

## 1. One-time repository and registry setup

Before the first real release, a repository owner must complete these GitHub/npm settings. They cannot be configured by files in this repository:

1. Make `EpicQuest-Studios/tenant-db` public when the project is ready for open-source publication.
2. In **Settings → Pages**, set **Build and deployment → Source** to **GitHub Actions**. The `pages` workflow deploys the documentation site; do not select a branch-deployed `gh-pages` source for this workflow.
3. Create npm access for `@epicquest-studios/tenant-db` under the EpicQuest Studios npm organization/account.
4. Choose one npm authentication mode:
   - **Preferred: npm Trusted Publisher OIDC.** Configure the npm package trusted publisher for repository `EpicQuest-Studios/tenant-db`, workflow `.github/workflows/release.yml`, and no required environment unless an environment is deliberately created. npm Trusted Publishing normally requires one token-authorized first publish before package settings exist; after that first publish, configure OIDC and retire the token.
   - **Token fallback.** Create a granular npm access token with publish permission for `@epicquest-studios/tenant-db` and store it as the GitHub Actions secret `NPM_TOKEN`. Never commit or print this token.
5. Confirm the repository remote is `git@github.com:EpicQuest-Studios/tenant-db.git` and that the person tagging the release has permission to push tags.
6. Optionally enable GitHub private vulnerability reporting so the process in `SECURITY.md` is available.

## 2. Prepare the release commit

On the release branch:

1. Set `typescript/package.json` `version` to the exact semver being released, without a leading `v`.
2. Add a `## [X.Y.Z]` section to `CHANGELOG.md` with user-visible changes, compatibility notes, and security notes.
3. Update documentation that mentions the version or installation command.
4. If dependencies changed, run `cd typescript && npm install --package-lock-only --ignore-scripts --no-audit --no-fund` and review `typescript/package-lock.json`.
5. Run the metadata-only check:

   ```bash
   node scripts/check-release-version.mjs --version 0.2.0-alpha.0 --skip-tags
   ```

## 3. Local verification

Use disposable PostgreSQL 18 databases only. The local examples below match the two development containers normally used for this repository.

```bash
npm ci
cd typescript && npm ci && cd ..
node scripts/check-module-dag.mjs
node scripts/check-markdown-links.mjs
npm run docs:preview

cd typescript
npm run typecheck
npm run build
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55432/tenantdb npm test
npm run verify:package
npm pack --dry-run
cd ..

cd go
go build ./...
go vet ./...
TENANTDB_PG_URL=postgres://postgres:postgres@127.0.0.1:55433/tenantdb go test -race -count=1 ./...
cd ..
```

Expected package-tarball properties:

- compiled `dist/` output, `README.md`, `BINDING.md`, `LICENSE`, and `package.json` are present;
- the pinned schema-reconciler runtime is embedded below `dist/vendor/schema-reconciler/` with its notice/license material;
- `node_modules`, `.test-dist`, source test trees, vendored `.tgz` files, `.npmrc`, environment files, credentials, and temporary files are absent;
- `npm run verify:package` installs the tarball in a clean consumer without the repository `.npmrc` and imports every public export.

Inspect the documentation preview in `/tmp/tenantdb-pages-preview` (or serve it with any local static file server). The build itself validates generated local links, assets, and anchors. Remove the preview directory after inspection.

## 4. Tag the release

Commit the release preparation first. Then create both tags at the same commit and push them together so the primary tag workflow can already see the Go companion tag:

```bash
git tag -a v0.2.0-alpha.0 -m "tenant-db v0.2.0-alpha.0"
git tag -a go/v0.2.0-alpha.0 -m "tenant-db Go module v0.2.0-alpha.0"
git push origin v0.2.0-alpha.0 go/v0.2.0-alpha.0
```

Pushing `v0.2.0-alpha.0` starts `.github/workflows/release.yml`. The workflow verifies:

- the npm package version and `CHANGELOG.md` section;
- the Go module path and the presence/commit equality of both release tags;
- Markdown links and the generated documentation site;
- TypeScript typecheck/build/tests and package clean-consumer smoke verification;
- Go build, vet, and race-enabled tests;
- SHA-256 integrity of the immutable npm tarball handed off from verification to publication.

The unprivileged verification job creates the release npm tarball and stores it with a SHA-256 checksum as an immutable workflow artifact. The privileged publication job downloads and verifies that exact artifact before publishing it with npm provenance. Prereleases use the first prerelease identifier as the npm dist-tag when it is a valid non-range tag (for example, `0.2.0-alpha.0` uses `alpha`); numeric, `vN`, wildcard-like, or `latest` identifiers deterministically fall back to `prerelease`. If the exact npm version already exists, publication is skipped cleanly and the GitHub Release is still reconciled: missing releases are created (marked as prereleases when appropriate), and existing releases have the tarball asset uploaded with `--clobber`. The `go/v*` tag is not a separate GitHub Release; it is the module tag consumed by the Go toolchain.

## 5. Manual workflow alternative

Use manual dispatch only when the tags already exist and point at the intended commit:

1. Open **Actions → release → Run workflow**.
2. Enter the exact version without the leading `v`, for example `0.2.0-alpha.0`.
3. Leave **publish_npm** false for a rehearsal. In rehearsal mode the workflow verifies the release but does not publish npm or create the GitHub Release.
4. Set **publish_npm** true for the real run. The workflow still verifies that both `v0.2.0-alpha.0` and `go/v0.2.0-alpha.0` exist and point at the checked-out commit.

Do not use manual dispatch to bypass failing tests, missing tags, or a missing changelog section.

## 6. Post-release verification

### npm

```bash
npm view @epicquest-studios/tenant-db@0.2.0-alpha.0 version dist.tarball dist.integrity --registry=https://registry.npmjs.org/
mkdir /tmp/tenantdb-consumer-check && cd /tmp/tenantdb-consumer-check
npm init -y
npm install @epicquest-studios/tenant-db@0.2.0-alpha.0 --ignore-scripts --no-audit --no-fund
node --input-type=module -e 'import("@epicquest-studios/tenant-db").then(m => console.log(Object.keys(m).length > 0 ? "npm import ok" : "empty package"))'
```

The npm package page should show provenance information when publication succeeded with provenance.

### Go

Immediately after tagging, direct mode checks the tag without waiting for the public module proxy:

```bash
GOPROXY=direct go list -m -json github.com/EpicQuest-Studios/tenant-db/go@v0.2.0-alpha.0
```

After the Go module proxy indexes the tag, also verify:

```bash
go list -m -json github.com/EpicQuest-Studios/tenant-db/go@v0.2.0-alpha.0
```

Consumers use `@v0.2.0-alpha.0` in `go get`/`go list`; the `go/` prefix appears only in the repository tag name (`go/v0.2.0-alpha.0`), not in the module version query.

### Documentation

Check the `pages` workflow deployment and open:

- <https://epicquest-studios.github.io/tenant-db/>
- <https://epicquest-studios.github.io/tenant-db/spec.html>
- <https://epicquest-studios.github.io/tenant-db/typescript/>
- <https://epicquest-studios.github.io/tenant-db/go/>

Confirm navigation, internal links, tables, code blocks, and the specification anchors render correctly.

## 7. If something goes wrong

- Do not republish over an existing npm version or move a tag. Publish a new patch/pre-release version instead.
- If the workflow fails before npm publication, fix the cause, tag the corrected commit with a new version if any public artifact/tag was already created, and rerun.
- If npm publication succeeds but GitHub Release creation fails, rerun the release workflow. It skips the existing immutable npm version and reconciles the GitHub Release instead of republishing npm.
- If the Go proxy does not immediately see a new pre-release, wait for indexing and use `GOPROXY=direct` for immediate verification.
