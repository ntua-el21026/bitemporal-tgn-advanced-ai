# Offline course work on a remote host

Use the [storage policy](STORAGE_POLICY.md) and the shared transfer procedure
in `docs/REMOTE_STORAGE.md`. This workflow covers a separate research
checkout. Keep the live controller, release package, private fleet state and
keys out of this workspace. The launcher checks accidental misconfiguration.
Host authorization, numerical qualification, object access and publication
approval are separate controls.

## Select the host

On the development machine, run only small checks such as the following.

```bash
python3 -IB -m unittest discover -s tests -p test_course_workspace.py
```

On an **approved remote Linux host**, use its qualified environment. Supply
the expected hostname from the approved inventory. Set the workspace to an
absolute native directory you control. Do not mount the bucket as a filesystem.
Use separate workspaces for the two course parts and for each new edition.

```bash
set -eu
umask 077
export NTUA_EXECUTION=remote
export NTUA_EXECUTION_HOST="${APPROVED_HOST:?}"
export NTUA_WORKSPACE="${APPROVED_WORKSPACE:?}"
cd "$NTUA_WORKSPACE/${CHECKOUT_NAME:?}"
python -IB tools/course_run.py check
```

The check requires a direct child checkout, a canonical workspace without
group or public write access, Python assertions, and the designated hostname.
It rejects WSL, mismatched hosts and missing configuration before creating
output. It never authenticates a host or downloads dependencies.

## Restore only what the workflow consumes

| Path under the workspace | Purpose |
|---|---|
| `$CHECKOUT_NAME/` | Pinned source, design and tables in a separate execution checkout |
| `bitemporal-tgn-storage/` | Selected immutable projections, workload annexes, custody records and object stores |
| `archive-index/` | Owner-only original course `sources/` and `evidence/` metadata, read-only |
| `bitemporal-tgn-advanced-ai-storage/` | Owner-only new indexes, private tables or report attempts |

Restore the pinned object versions and verify the full content before use.
Retain the private transfer manifest and source revision with the attempt.
Map the archived course index subtrees into `archive-index/` on the remote
host. Keep the original directory layout under the storage root for the other
objects. Never rewrite a historical index or follow its old machine paths.
Use sealed database files and closed checkpoints. Preserve the authoritative
writer and use only approved snapshots for transactional stores.

For the four published reports, the checkout and compatible report
environment suffice. Run `python -IB tools/course_run.py report` or select
one with `--only 01` through `--only 04`. Each invocation creates a distinct
private directory under `review/`. Rendering can update generated SVG files
in the execution checkout. Review those changes separately. See the
[reproduction guide](REPRODUCTION.md) for a full new source and evidence edition.

## Recover a selected complete member

For each requested baseline member, restore its historical source summary,
the two index headers and inventory, processed database and manifest,
freeze and annexes, sealed custody registry and catalog, heuristic evidence,
and all referenced stage objects including receipts. Use only locations
relative to `bitemporal-tgn-storage/` for the two directory arguments and
any additional `--store`. Supply the member and paths from the private manifest.

```bash
python -IB tools/course_rebuild.py \
  --freeze "${FREEZE_REL:?}" --custody "${CUSTODY_REL:?}" \
  --member "${DATASET:?}/${MODEL:?}/${SEED:?}"
```

Repeat `--member` for the union needed by one run. Start with no course
output directory. The tool reconstructs a new edition with the registered
N01 scanner and N02 evidence reader. It checks the full database against the
frozen hash, compares the original and rescanned summaries excluding host
locations and filesystem timestamps and inode, and binds the actual file
identity. The original filenames, lengths and scientific commitments must
match. Every resolved copy of each selected stage object is checked against
its exact length and SHA-256. A changed target, incomplete member or absent
input blocks the completion receipt. Unselected members remain outside its
scope. Partial and failed experiments stay in the historical archive.

A completed `restored.json` links the old and new index commitments and
lists the checked members. Preserve the original and derivative separately.
This receipt covers input restoration only. Keep all existing downstream
lineage, numerical, independent readback and production admission checks.
For an interruption, retain the incomplete folder and diagnostic logs,
reuse verified immutable inputs and retry in a fresh workspace. Never feed an
incomplete edition to a consumer. Archive finished attempts and failures
with the shared publication and independent recovery procedure before
retiring any necessary copy.
