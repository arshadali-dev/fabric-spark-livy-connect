# Publishing a preview to PyPI

This procedure prepares and publishes a **wheel**, not an internal documentation
archive. A source distribution is built locally/CI to verify that the wheel can
be reproduced from the selected source, but is not selected for PyPI upload.
The workflow must be dispatched explicitly; editing these files does not publish
anything.

## Manual two-wheel handoff

The repository's [dist](dist/) directory contains the connector wheel and a
separate owner-approved Microsoft Fabric Livy SDK wheel. Users install the SDK
first, then the connector, following the [installation guide](docs/installation.md#install).
The wheels are not a complete offline dependency bundle.

When refreshing this handoff:

1. Build the SDK from the approved immutable source commit recorded in
   [SDK installation and migration](docs/installation.md#fabric-livy-sdk-default), or obtain
   its verified owner-supplied wheel. Preserve its embedded license and verify
   the source identity and SHA-256; a shared version string is not sufficient.
2. Build the connector from the intended source after updating its documentation.
   Keep both wheels separate; do not embed the SDK or publish it to PyPI through
   this connector's release workflow.
3. Keep only the intended wheel pair in `dist` and regenerate `dist/SHA256SUMS`
   for exactly those files. If either wheel changes, refresh the manifest.
4. Validate both wheel archives and metadata, install both into a clean
   environment, run `pip check`, and verify default SDK mode plus explicit custom
   fallback. The SDK build must match the candidate qualified by the connector.
   Use Twine 7 for the SDK's metadata version 2.5; older validation tools may
   reject that metadata even though pip can install the wheel. Twine is a
   maintainer-only validation tool, not a user installation prerequisite.

The current handoff is a development build, not a new published
`1.0.0` release. Before publishing changed connector bytes, assign a new release
version and update the filenames, links, tests, and checksums as described below.
The SDK remains an engineering candidate; co-location does not change its
support status.

The connector now defaults to `livy_client="sdk"` in both normal and
debugger-safe sessions. Explicit `livy_client="custom"` remains supported.
Its packaging extra is optional only to preserve custom-only installations;
SDK mode requires the approved SDK package and never silently falls back.
Do not imply that installing a historical PyPI release installs this migration.
Qualify the wheel pair, not just either package's version number. See the
[current qualification snapshot](docs/development.md#current-validation) for passed and
unexecuted gates.

## Current preparation status

As of December 12, 2026, private `main` includes the SDK migration, HC example
diagnostic fix, cross-process logging fix, and simplified linked documentation.
The [qualification record](docs/development.md#current-validation) records
3,868 offline passes and the separate dual-backend live/example repeat.

A separate, one-root-commit candidate and source ZIP were prepared locally.
They are not a public release or a source of approval. Subsequent documentation,
presentation, PDF or wheel changes require a fresh reviewed snapshot; do not
silently replace an immutable earlier candidate. Keep private/public commit
mappings outside the public source tree. No public repository, PyPI upload,
SDK redistribution approval or hosted-matrix success follows from local prep.

The [presentation guide](presentations/fabric-spark-livy-connect/README.md)
links the editable deck, offline browser version and GitHub-viewable PDF.
Review all three before sharing; verify passing hosted results for the exact
release revision, choose an appropriate new release version, and complete the
remaining publication requirements below.

## Public snapshots exclude private specs

Keep the `specs` directory tracked in the private development repository. The
root `.gitattributes` marks `/specs export-ignore`, so `git archive` omits that
directory, including nested files, from new source exports. This does **not**
remove specs from Git history, a clone, a branch push, or a mirror. Adding it to
`.gitignore` would not hide files that are already tracked either.

For each public candidate:

1. Select the reviewed, committed private revision and resolve its tree with
   `git rev-parse "<reviewed-private-commit>^{tree}"`. Create a **new** ZIP using
   `git archive --format=zip --output=<new-snapshot.zip> <reviewed-private-tree>`.
   Exporting the tree also avoids embedding the private commit ID in ZIP metadata.
   Do not copy the checkout, use `--worktree-attributes`, or push a private branch
   to the public repository.
2. Verify that neither the ZIP nor its extracted file tree contains `specs/`,
   `.git/`, local credentials, logs, or environments. Check presentation notes and
   public links too; public guides must not depend on private specs.
3. Validate the extracted source, examples, documentation tests and wheel handoff.
   Private spec checks run only where the private directory is present; public
   documentation checks must still run.
4. For the first public import, initialize a separate Git repository from that
   export and create one root commit, with **no private parent/history**. For later
   updates, apply the reviewed exported files through a PR on the existing public
   history, retaining the exclusion and checking removals. Never merge private Git
   history into the public repository.
5. Record the private revision, public revision and ZIP checksum in a private
   release record. Never overwrite an earlier snapshot or include that mapping in
   the public export. Candidates created before this exclusion policy may contain
   specs and must not be used for publication.

The archive exclusion is a convenience and regression-tested policy, not a
general confidentiality filter or publication approval. Review every exported
file and embedded binary before an explicitly authorized public push.

## One-time owner setup

1. Keep private development in `arshadali-dev/fabric-spark-livy-connect-pr`.
   Publish reviewed snapshots into `arshadali-dev/fabric-spark-livy-connect`
   with independent history. Export an approved commit to a separate directory;
   never copy `.git`, mirror-push, or repoint the private checkout's `origin`.
   Review the exported content, binaries and presentation notes for disclosure.
   The initial public snapshot has one root commit; later releases use ordinary
   public PRs, never rewritten history. Record private/public commit mappings in
   private release records. Public package metadata already targets this destination.
2. Enable GitHub private vulnerability reporting and verify the link in
   [SECURITY.md](SECURITY.md) works for an external reporter.
3. Protect `main` and release tags. Require review and successful CI, restrict
   who can create/update release tags, and disable force-updates of release tags.
4. Create GitHub environments named `testpypi` and `pypi`. Require maintainer
   approval, prevent self-approval/bypass where available, and allow only `main`
   as a deployment ref. The workflow runs from `main` and receives the release
   tag as an input. Verify that your repository visibility and GitHub plan
   support these protections. Merely naming an environment in YAML does not
   configure them.
5. Sign in to [PyPI](https://pypi.org/) with a maintainer account protected by 2FA.
   Add a [pending Trusted Publisher](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)
   for the first release, or an
   [existing-project publisher](https://docs.pypi.org/trusted-publishers/adding-a-publisher/):

   | Field | Value |
   | --- | --- |
   | PyPI project | `fabric-spark-livy-connect` |
   | GitHub owner | `arshadali-dev` |
   | GitHub repository | `fabric-spark-livy-connect` |
   | Workflow filename | `release.yml` |
   | Environment | `pypi` |

   Configure TestPyPI separately with the same project/repository/workflow and
   environment `testpypi`. PyPI and TestPyPI accounts/configuration are separate.
   A pending publisher does not reserve a project name. Confirm ownership and
   availability; do not upload under another project's name.

No long-lived PyPI API token is required. Publishing uses GitHub OIDC and a
short-lived token restricted by the configured Trusted Publisher. Do not add
PyPI passwords or tokens to the repository or workflow.

The release workflow refuses to publish from the private development repository.
Before dispatch, obtain owner approval to redistribute the exact SDK candidate
publicly, retain its MIT notice, and explicitly confirm
`sdk-redistribution-approved=true`. The checkbox records approval; it does not
grant rights or imply a Microsoft support commitment.

## Prepare an immutable source

1. Resolve security findings, review dependency advisories and license obligations,
   and approve content intended for external distribution. A clean scan is not
   a security certification.
2. Set the PEP 440 version in `pyproject.toml` and the package's `__version__`,
   currently `1.0.0`. Update the README's versioned examples and wheel link.
   Never reuse a published filename for different bytes; use a new version for
   changed releases. The final version identifier does not remove the documented
   preview limitations.
3. Run CI and any separately authorized live acceptance needed for the change.
   Review skips, cleanup failures, minimum-Python coverage, and release notes.
4. Commit the intended files only. Remove or explicitly include untracked
   examples; do not package from an ambiguous working tree.
5. Create a matching `v<version>` tag on the reviewed commit on `main`.
   Do not move the tag after distribution. Generated PyPI README links point
   to this tag rather than a moving branch.

## Mandatory SDK and custom gates

Ordinary CI, the manual SDK rehearsal and publication all call
[validation.yml](.github/workflows/validation.yml). It builds the connector from
its sdist, stages the approved SDK wheel, and hashes the complete bundle. The
shared [artifact verifier](tools/release_artifacts.py) checks the exact file set,
manifest, SDK digest, metadata and embedded license before installation.

- The build must reproduce the committed handoff wheel bytes and two-entry manifest.
  Windows/Linux x Python 3.11-3.13 jobs also rebuild from their own checkout through
  an sdist and compare the resulting wheel bytes. Equivalent source is not sufficient.
- Windows/Linux x Python 3.11-3.13 jobs install both validated wheels, verify
  isolated SDK imports and run regressions with required-SDK collection enabled.
- Separate Windows/Linux custom-only jobs install no SDK and exercise custom
  transport, worker, reuse and missing-dependency contracts.
- The runtime advisory audit installs both wheels into a tool-free environment.
  HTTPX, HTTPcore and all other resolved third-party runtime dependencies remain
  in its inventory and advisory query. Only the two local distributions are
  excluded from that query; both still require source/advisory review.

No private SDK clone or token is needed. A configured hosted matrix is not an
executed result; require successful runs for the exact release revision.

## Build and inspect

Use a clean checkout and a fresh output directory, so old wheels cannot be
accidentally published:

The [Git attributes](.gitattributes) require LF text, preserve Windows command-file
endings, and disable text conversion for distribution binaries. Existing Windows
working copies can retain CRLF package files: use a fresh checkout for release builds.
The build backend and README plugin are pinned in [pyproject.toml](pyproject.toml).
The wheel build hook in [hatch_build.py](hatch_build.py), also included in the sdist,
sets ZIP creator-OS metadata to `0`, matching the approved Windows-built handoff.
Without this build step, Python defaults to `0` on Windows and `3` on Linux, so
identical package contents produce different wheel checksums. The hook preserves
entry contents, permissions, timestamps and ordering, using DEFLATE level 6 as in
the pinned backend. This does not change wheel compatibility tags or runtime code.
Regression tests require both creator-OS variants to reproduce the committed wheel
byte-for-byte. Qualify and rebuild the handoff when updating the backend, plugin or
hook; do not repair a candidate after validation or weaken an exact-byte comparison
to make a mismatch pass.

```powershell
python -m pip install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
python -m pip install -e ".[dev,sdk]"
python -m build --outdir build\release
python tools\release_artifacts.py stage-sdk dist build\release
python tools\release_artifacts.py verify-handoff build\release dist --version 1.0.0
python -m twine check --strict build\release\*
Get-FileHash build\release\*.whl -Algorithm SHA256
```

For an intentional artifact refresh, follow the handoff steps above before running
`verify-handoff`. A stale wheel or checksum must fail this check, even if installation
and metadata checks pass. The three-distribution CI manifest remains separate from
the public handoff's two-wheel manifest.

The build converts repository-relative README links into versioned GitHub URLs
for PyPI. It leaves same-page anchors and external URLs unchanged. Check that
the release tag and linked public files actually exist before uploading.
Run the wheel in a clean environment and verify it imports from that environment,
not an editable checkout.

For a runtime-dependency advisory scan, install only the approved wheel pair in a fresh
environment and audit that interpreter, not an unrelated workstation's packages:

```powershell
python -m venv --without-pip build\audit-env
python -m pip --python build\audit-env\Scripts\python.exe install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
python -m pip --python build\audit-env\Scripts\python.exe install build\release\fabric_spark_livy_connect-1.0.0-py3-none-any.whl
python -m pip --python build\audit-env\Scripts\python.exe freeze --all --exclude fabric-spark-livy-connect --exclude microsoft-fabric-livy | Set-Content -Encoding utf8 build\runtime-requirements.txt
python -m pip_audit --requirement build\runtime-requirements.txt --no-deps --disable-pip --strict --format json
```

The environment intentionally contains no seeded installer or development tools.
The connector and owner-supplied SDK candidate are excluded only from the public
package-index advisory query; both sources require separate review and upstream
advisory tracking. This exclusion is not a security approval. Every remaining
runtime dependency is retained in the exact-version requirements file.
Review failures and any packages that the advisory service cannot assess; do not
silently ignore them. Inventory runtime licenses separately, including the
upstream Spark client and transitive dependencies. An SPDX inventory is evidence
for review, not legal approval. The wheel contains the project's MIT license;
dependencies remain separately distributed packages with their own obligations.

## TestPyPI, then PyPI

First make the reviewed public snapshot, matching tag, and two-wheel handoff
available anonymously. The tagged connector wheel must equal the newly built
validated wheel, and its two-entry `dist/SHA256SUMS` must identify that exact pair.
Do not make an SDK artifact public until its owner has approved redistribution.

Dispatch `release.yml` **from public `main`**, with `target=testpypi`,
`sdk-redistribution-approved=true`, and `tag=v<version>` (for example, `v1.0.0`).
Approve only after checking the
validation jobs and the artifact/checksum output. The workflow validates the
selected tagged main commit, rechecks tag identity after approval, and selects
only the newly built, verified connector wheel for upload. It checks anonymous
public documents, issue/private-reporting availability, downloaded wheel bytes,
and public handoff checksums before either TestPyPI or PyPI publication. The SDK
is distributed separately; this workflow never uploads it to PyPI.

Run the same fail-closed availability check locally against a validated bundle:

```powershell
python tools\release_artifacts.py public-preflight build\release --version 1.0.0
```

Repository creation/visibility, reporting settings, protected environments,
publisher configuration and hosted execution are owner-operated gates. Changes
to this repository do not complete them automatically.

Verify the TestPyPI project page renders correctly and download its wheel in a
fresh environment. Do not use `--extra-index-url` to mix TestPyPI with PyPI:
that can select unrelated packages from the wrong index. Download the target
wheel without dependencies from TestPyPI, then install that local wheel with
dependencies resolved from the intended production index:

```powershell
python -m pip download --index-url https://test.pypi.org/simple/ --no-deps --only-binary=:all: --dest build\testpypi fabric-spark-livy-connect==1.0.0
python -m pip install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
python -m pip install --index-url https://pypi.org/simple/ build\testpypi\fabric_spark_livy_connect-1.0.0-py3-none-any.whl
```

After acceptance, dispatch from `main` with `target=pypi`, using the same
immutable `tag`, and approve the production environment. Validate the production
wheel/hash from the workflow; separate builds should not be assumed byte-identical
without checking.
Create GitHub release notes with the PyPI link and the published wheel's checksum,
clearly stating the documented preview limitations. GitHub-hosted copies must
match the published bytes.

Finally, test a clean, external installation from PyPI:

```powershell
python -m pip install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
python -m pip install --index-url https://pypi.org/simple/ fabric-spark-livy-connect==1.0.0
python -m pip check
python -c "from fabric.spark.livy.connect import FabricSparkSession; print(FabricSparkSession.__module__)"
```

Check the package page, metadata links, private security-reporting route, and
installation as an external user. These checks cannot be completed before the
account setup and authorized upload.

## If a release is wrong

Stop further promotion. Investigate the exact uploaded hash and tag. Do not
overwrite or retag the release. Use PyPI's yank controls when appropriate,
publish a corrected version, and explain the impact and upgrade path. Keep
credentials and vulnerability details out of public release notes until
coordinated disclosure.
