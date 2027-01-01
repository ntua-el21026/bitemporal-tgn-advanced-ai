# Advanced AI repository instructions

## Standing storage policy

Read the [storage policy](docs/STORAGE_POLICY.md) before planning work.
Keep the laptop for development and lightweight checks. Run scientific jobs
on approved remote hosts and retain permitted artifacts in private SLICES S3.
The **500 MiB** laptop target covers all three projects together. Never
silently download missing inputs, create a local backup, or use the laptop
as a fallback worker. Preserve existing evidence and active campaigns.

Use the [remote course workflow](docs/COURSE_WORKSPACE.md) for all new
offline executions. Codex, DeepSeek, ChatGPT and human contributors share
the same execution and retention limits. Preserve historical instructions
as evidence when superseding older local examples.

## Course workflow

Read the research protocol and the relevant reproduction guide before
changing scientific work. Keep canonical notebooks clean. Preserve the
published tables, registered operators, and controlled evidence. Apply the
same storage rules to Parts A and B. Use separate remote output locations
for each part and leave the other part's running jobs undisturbed.

Keep the public repository free of private paths, raw data, credentials,
model payloads, and operational records. Review the staged diff and use
explicit paths when committing.

## Storage commands

Codex, DeepSeek, ChatGPT and human operators follow the same placement rules.
Use the [remote storage commands](docs/REMOTE_STORAGE.md) for footprint checks,
version-pinned transfer and remote execution. Run the staged guard before
committing. Keep private adapters, grants and recovery keys outside Git.
