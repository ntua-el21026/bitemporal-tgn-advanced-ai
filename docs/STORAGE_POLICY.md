# Storage policy for the thesis and Advanced AI

Effective January 1, 2027 for new work in diagnosis, recovery, and both
course parts. Apply this policy across branches. It supersedes earlier
laptop defaults. Historical measurements, protected files, and scientific
requirements retain their original meaning.

## Where work belongs

| Location | Role |
|---|---|
| Development laptop, including WSL | Git, source, tests, clean notebook sources, documentation, lockfiles, and small manifests. Use lightweight checks with tiny synthetic inputs. Preserve tracked historical evidence. |
| Approved remote compute | Training, numerical experiments, profiling, report execution, and recovery. Stage only the verified inputs needed for the run on a suitable remote filesystem. |
| Private SLICES S3 | Primary durable store for permitted datasets, processed inputs, weights, checkpoints, traces, run outputs, logs, receipts, and completed reports. Retain failed and partial attempts with their provenance. |
| Independent off-laptop storage | Keep a separately recoverable copy of irreplaceable evidence. Keep recovery keys separate from the data. |

Target **500 MiB or less combined** on the laptop across all three projects,
including Git metadata, worktrees, ignored files, sibling stores, and
project-specific caches. Do not start local scientific workers, mirror buckets,
build large environments, or keep local backups. Remove only disposable
scratch created by the current task after checking that it holds no evidence.
An existing excess calls for a migration plan, never automatic deletion.

For a footprint review, pass all project-owned roots together to GNU
`du -x -s -B1 -c -- "${roots[@]}"` in Bash. Populate the `roots` array with
the actual checkouts, shared Git directories outside them, and separate
data and cache directories. Include each root once, check for read errors,
and count shared hard links only once. Account separately for files outside
WSL. Do not equate this total with space returned to the host filesystem.

Use the shared storage commands in `docs/REMOTE_STORAGE.md` for aggregate
accounting and version-specific transfers. Follow the [course workspace
guide](COURSE_WORKSPACE.md) before rendering, rebuilding an index, or running
a course study. Never use a historical machine path to locate a missing
input. An incomplete restoration is ineligible for research execution.

## Before executing or transferring

1. Check the execution host, destination, access rights, data permissions,
   retention period, and available space including old versions and staging.
   If a required remote resource is unavailable, defer the affected step and
   continue independent work. Never fall back to laptop storage.
2. Keep credentials, signing keys, private locations, and restricted metadata
   out of Git. Use scoped access and encrypt sensitive exports before upload.
   Never include secrets in archives. Keep private manifests in protected storage.
3. Preserve the active writer, locks, leases, and timing boundaries. Keep live
   databases and mutable state on their designated execution volumes. Export
   only closed artifacts or consistent snapshots through the existing owner.
   Keep archive transfers separate from production traffic and object keys.

## Publication and recovery

- Use immutable keys and resumable transfers. Reuse verified shared inputs
  by content identity where access permits. Keep each project's lineage and
  each attempt distinct. Avoid blind sync, overwrites, and remote deletion.
- Record the source revision, input identities, run and attempt, logical path,
  byte length, SHA-256, and returned object version. Read back the pinned
  version and compare every byte count and digest before declaring it verified.
- Before retiring existing copies, confirm independent custody where required,
  restore on an isolated remote host, and validate the consuming workflow.
  Check for active users, aliases, and uncommitted work. A digest alone cannot
  recover a payload. Version history in one bucket is not independent custody.
- Report remaining local usage, unverified items, and any retention or restore
  gaps. This policy does not authorize a migration, deletion of existing
  material, campaign changes, or additional spending.

## Storage commands

Use the [remote storage commands](REMOTE_STORAGE.md) for footprint checks,
version-pinned transfer and remote execution. Run the staged guard before
committing. Keep private adapters, grants and recovery keys outside Git.
