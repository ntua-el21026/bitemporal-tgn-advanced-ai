# Remote storage and execution

The [storage policy](STORAGE_POLICY.md) governs placement. This procedure applies
to human operators, Codex, DeepSeek and ChatGPT across active branches.
Keep credentials, grants, receipts, private paths and research payloads outside Git.

## Development

Use Python 3.11 or later. Maintain an absolute, one-path-per-line inventory
outside Git of every owned root on the development filesystem. Include linked
worktrees, common Git directories, ignored inputs, private tooling and dedicated
caches. Supply allocated bytes on other filesystems separately. Refresh the
inventory when ownership changes.

~~~bash
python3 -IB tools/academic_storage.py audit --inventory "$INVENTORY" --external-bytes "$OTHER_BYTES"
python3 -IB tools/academic_storage.py guard --inventory "$INVENTORY" --external-bytes "$OTHER_BYTES" --planned-bytes "$NEW_BYTES"
python3 -IB tools/academic_storage.py staged
python3 -IB -m unittest discover -s tests -p test_academic_storage.py
~~~

The audit counts allocated blocks once per device and inode, includes hidden
entries, avoids following links and refuses nested mounts. Check independent
volumes separately. The guard exits 2 on excess, a payload candidate, an
environment or an incomplete scan. Review flags against tracked historical
exceptions. The staged check inspects additions and changes, rejects common
payload types and blobs over 4 MiB and can run as a pre-commit hook. Integrate
it without overwriting existing hooks. Check the combined budget before
generating files. No command prunes evidence. Checks cover supplied roots
and commands. External downloaders and direct calls to historical binaries
remain outside this boundary.

## Private broker

Use an owner-only adapter outside the checkout. The adapter is trusted code.
Its `connect()` returns an `academic_vault.Vault` built with a private SLICES
S3 adapter, a protected 32-byte key loaded with `secret`, a private SQLite
index, the authorized quota and a reserve in bytes. Install cryptography in
the approved transfer environment. Keep the master key separately recoverable.
Never send it or long-lived S3 credentials to a compute host.

The adapter exposes `BUCKET`, `client()` with TLS verification,
`inventory()` including versioning status, current and prior object bytes and
incomplete uploads in `used_B`, and `single(name, data, digest)`. The last
method uses conditional creation, SHA-256 metadata named `sha256` and returns
false only if the object already exists. The broker reads each new block back
at a pinned version, checks encrypted and plaintext digests and compares the
original bytes. Its private index caches prior proofs. Use a fresh index and
a pinned directory for disaster recovery.

Store only screened, authorized immutable exports. An approval is an owner-only
JSON record from the approved closing procedure with `closed` and `screened`
both true, a safe logical `path`, nonempty `provenance`, exact `size`, full
`sha256` and ordered `block_sha256` values for contiguous 16 MiB blocks.
Identify the study, attempt, producer revision, dependencies, authorization
and retention in provenance. Include failed and interrupted attempts.
Use distinct paths for distinct revisions. Obtain a consistent owner export
for transactional state before screening. Never pipe a changing file or a
credential store. The checks bind the stream to a reviewed export. They cannot
establish its data rights or replace independent approval.

~~~bash
set -euo pipefail
umask 077
broker() { "$BROKER_PYTHON" -B tools/academic_broker.py --adapter "$ADAPTER" "$@"; }
broker usage
ssh -T "$APPROVED_HOST" "$CLOSED_EXPORT_COMMAND" |
  broker publish --approval "$APPROVAL" > "$NEW_LOCATOR"
broker list
~~~

Use a fresh locator filename. Pin its digest and version through the authorized
private record. The encrypted page directory is referenced by a MAC-checked
locator. On interruption, reissue the verified export. An incomplete stream
cannot publish a file entry. The protocol uses independent conditional PUTs
and requires no new multipart sessions. Never remove unrelated uploads.
Check quota, earlier versions, project expiration and recovery material before
each transfer and at retention review. Renew or arrange an authorized export
well before expiry. Object versions share a failure domain.

## Selective restore

Prepare a private native Linux workspace with mode 0700 owned by the execution
user. Verify provider identity, permissions, volume, numerical qualifications
and capacity separately. Bind a trusted remote profile to that host with
`NTUA_EXECUTION=remote`, `NTUA_EXECUTION_HOST` equal to its registered hostname,
`NTUA_WORKSPACE` equal to that absolute workspace, `NTUA_CACHE_LIMIT_BYTES`
equal to the cache budget and optional `NTUA_FREE_RESERVE_BYTES` for free
headroom. The default reserve is 1 GiB. Keep checkouts immediately below it.
Never set this profile on the laptop. Select the smallest prefix required
by the study. Use pinned SSH host keys and a noninteractive private connection.
The remote profile must load before the following commands.

~~~bash
broker grant --locator "$LOCATOR" --select research/run/inputs |
  ssh -T "$APPROVED_HOST" 'python3 -IB tools/academic_storage.py restore --manifest - --select research/run/inputs'
python3 -IB tools/academic_storage.py status
python3 -IB tools/academic_storage.py run --scratch-bytes "$RESERVED" -- "$APPROVED_LAUNCHER"
~~~

The last two commands run on the execution host. The manifest travels over
authenticated stdin. It contains short-lived version-specific HTTPS grants
and per-object decryption material. Never log, cache or pass it in arguments.
A file grant requires a separately authenticated SHA-256 via `--digest`.
Pack small members only within one access domain because each grant authorizes
the entire encrypted block. Split long transfers before grant expiry.
On retry an existing file must pass full length and digest verification.
An interrupted file is never accepted. Review orphaned temporary directories
on the private volume only after checking owner, process, path and contents.
Avoid clearing shared caches. Use an isolated allocation or a filesystem
quota for hard run limits. The client preflights capacity and cleans its own
temporary directory on normal exit or a handled exception.

For long jobs run the qualified launcher under the host's existing supervisor,
preserving its leases, logs, checkpoints, recovery, shutdown protections and
authoritative writer. Use the study monitor for progress. A running process
alone provides no scientific acceptance. Validate restored inputs with the
original consumer and compare scientific identities, including typed state
where applicable. Keep source copies until applicable recovery, custody and
retirement checks have succeeded. Neither migration nor restoration authorizes
a new scientific run, a changed runtime or a production transition.
