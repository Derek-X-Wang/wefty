# Always-on Workspace: storage, versions, and conflict rules

Date: 2026-12-26. Contract: [#1762](https://github.com/Derek-X-Wang/wefty/issues/1762) item W1.
Method: this repository at `2b616529`, `ctxfs` at `8613f2f3`, Git 2.52
documentation, and one local size measurement. No wefty code was written or run
for this note.

Legend: **[VERIFIED]** = read in the named source, or measured as described.
**[PROPOSAL]** = design in this note. Nothing here is built. **[UNVERIFIED]** =
an assumption that a later item must test.

## Answer

A Workspace can be built from parts wefty already understands: Git blobs and
trees for content, one database row for the head, and the Attempt fence for
authority. It does not need a new filesystem.

**Recommendation [PROPOSAL]:**

1. **Identity: Git-compatible blobs and trees**, hashed over raw file bytes.
   `ctxfs`-style manifests bring no benefit that pays for a second format.
2. **Owner: L1.** The head can then move in the same transaction that accepts an
   Attempt's completion, so a lost Attempt can never move it.
3. **One physical object store per Workspace.** Objects are deduplicated inside
   a Workspace, never across Workspaces. This keeps deletion provable.
4. **A result that loses a race goes to a side branch.** The head does not move
   and nothing is merged. The caller decides.
5. **First build slice: opt-in file return for `wefty exec`.** Existing exec
   captures do not change.

The owner accepted seven design defaults on 2026-12-26. They are at the
[end of this note](#owner-decisions).

## 1. Nouns

**[PROPOSAL]** The W2 draft in [`CONTEXT.md`](../../CONTEXT.md) holds the
definitions. This is the model behind them.

| Noun | What it is | Can it change? |
| --- | --- | --- |
| Workspace | A named, durable file tree with history, owned by one submitter | Its head and branches move |
| Workspace version | One root tree, its parent version, and who wrote it | Never |
| Workspace head | The version that new work starts from | Yes, by a checked update |
| Workspace branch | A named version beside the head, normally a result that lost a race | Until resolved or expired |
| Attach | Fresh compute starts from the current head | n/a |
| Resume | Paused compute continues on the version it paused on | n/a |
| Workspace handoff | One compute commits a version; other compute starts fresh from it | n/a |

A version points to a complete tree, not to a delta. Deleting an old version
therefore cannot damage a newer one.

A *fork* creates a new Workspace from one version. A *branch* stays inside its
Workspace.

## 2. Storage layout on the control plane

**[VERIFIED]** An ordinary local `wefty exec` keeps its capture on the submitting
machine. Cross-node and Restartable exec upload a bundle to L3, which keeps it in
a private folder beside its database. The default caps are 256 MiB per capture
and 2 GiB in total. L3 deletes a bundle when the Runs that use it end
([exec contract](../contracts/exec.md)).

**[PROPOSAL]** The Workspace store sits beside the L1 database:

```text
<l1 data>/workspaces/<workspace_id>/
  objects/<2 hex>/<rest>    Git loose objects: blobs and trees
  staging/<upload_id>/      uploads that no version uses yet

L1 database
  workspaces                id, name, owner, object format, state, limits
  workspace_versions        id, tree, parent, writer, source, created_at
  workspace_refs            head and side branches -> version, ref revision
  workspace_uploads         id, writer, expiry
  workspace_placements      Node, purpose, state: every copy wefty sent out
```

Rules:

- **Bytes first, then the row.** Write objects to a temporary file, check the
  hash, sync the file, rename it, and sync its folder. Commit the version row only
  after every object of the tree is durable. A crash leaves unused objects, never
  a version with holes. Startup removes interrupted uploads.
- **One lock per Workspace covers publishing and pruning.** Otherwise pruning
  could delete an object that a new version has just decided to reuse.
- **Loose objects only in the first cut.** Packs save space, but deleting one
  object from a pack means rewriting the pack. Measure before adding them.
- **Encode blobs and trees in Go.** The format is a short header, the content,
  and zlib. The control plane does not need to run `git`. A test can use the
  real `git fsck` as an independent check.
- **A version is a wefty record, not a Git commit.** It must hold facts that a
  commit has no field for: Attempt, fence, Run, and retention. An export can
  write a normal commit for it.

### Measured sizes

**[VERIFIED]** One run on one Apple silicon Mac, warm file cache, Git 2.39:

| Tree | Files | Raw | Loose objects | Hash and write | Hash only |
| --- | ---: | ---: | ---: | ---: | ---: |
| wefty, tracked files | 2,297 | 28.7 MB | 9.2 MB | 2.1 s | 0.08 s |
| One JavaScript `node_modules` | 4,387 | 107.1 MB | 36.9 MB | 4.5 s | 0.17 s |

- The median of the last 200 non-merge wefty commits adds about 108 KB of files before
  compression. The 95th percentile is 957 KB.
- A full-history bundle of wefty is 14.8 MB today.

Two conclusions follow. Sending only missing objects matters more than the
choice of hash. Dependency folders dominate the cost, so they stay out of the
first cut.

### Copies on a Node

**[PROPOSAL]** A Node keeps a cache per Workspace and builds an ordinary
directory from it.

- The cache holds **uncompressed** files, because a compressed Git object cannot
  be cloned into place. It checks each hash on arrival.
- Clone each file with `clonefile` on macOS or `FICLONE` on Linux. Fall back to a
  plain copy where the filesystem has no clone support. Apple's manual advises
  against `clonefile` for whole directory trees, so clone per file.
- **Never hard-link** the cache into a working directory. A payload could then
  change the cache.
- Refuse a tree that the Node cannot hold faithfully. Two names that differ only
  in letter case collide on a default macOS volume.
- Refuse absolute paths, `..`, and any `.git` path component, including case
  variants. Never write through a symlink.

## 3. Git-compatible objects or `ctxfs`-style manifests

**[VERIFIED]** `ctxfs` is a read-only mounter for GitHub repositories. It has no
writable layer, versions, or forks to reuse. Its directory digest is SHA-256 over
a JSON list of entries. Its file digests are Git blob SHA-1 values taken from
GitHub, so `ctxfs` is itself a mix of both schemes. Its useful ideas are the
fan-out folders, write-then-rename, lazy fetch, a size-limited cache, and a
version number in stored metadata.

| Question | Git blobs and trees | SHA-256 directory manifests |
| --- | --- | --- |
| Fits exec captures | Directly: same objects and rules | Every file is hashed again and mapped |
| Return as a Git ref | Yes, when object formats match | Needs a conversion step |
| Inspect with standard tools | `git diff`, `git fsck`, bundles | wefty tools only |
| Hash strength | SHA-1 or SHA-256 per repository | SHA-256 |
| File facts | Content, executable bit, symlink | Any field we add |
| Empty folders | Not represented | Can be represented |
| Size of a file before fetching | Needs a separate index | Can sit in the manifest |
| Large files | One object per file | Can add chunks later |
| Code to own | Small encoder, known format | Encoder, canonical form, diff, export |

**Default: Git-compatible.** `wefty exec` captures stay Git-based, which is the
condition #1762 sets. The gaps are small: keep file sizes in an index, and
document that empty folders, timestamps, owners, and extended attributes are not
kept. Exec captures already drop empty folders.

**Object format.** **[VERIFIED]** Git documents no interoperability between SHA-1
and SHA-256 repositories. Git itself calls SHA-1 weak and ships a hardened
version by default. **[PROPOSAL]** Therefore:

- A Workspace fixes its object format at creation.
- Created from a Git checkout: use that repository's format. Otherwise results
  cannot return as a Git ref.
- Created without one: use SHA-256.
- The store also records a SHA-256 of each object's content. The "which objects are
  missing" exchange compares **both** values, even for an ID the store already
  has. The same ID with a different SHA-256 is refused. SHA-1 is then a name, not
  the security check.

**Encoding.** A Git object ID covers the type and length header plus the content.
Trees use Git's canonical entry order. The supported modes are file, executable
file, symlink, and folder. Submodule links are refused in the first cut.

**Raw bytes.** Hash files without Git clean filters, as exec captures do now.
Otherwise line-ending or LFS filters could change what comes back.

## 4. How the ADRs fit together

### Head updates: ADR-0003

**[VERIFIED]** A first-time write that needs current authority is checked against
the Job, Attempt, fencing token, boot session, authority generation, and Lease, in
the same transaction as the write. Late evidence and completion replay have
narrower rules and grant no authority
([lease contract](../contracts/lease-fencing-dispatch.md)).

**[PROPOSAL]** A Workspace result is a first-time authoritative write. It adds one
check: the head must not have moved since the Job's starting version was fixed.

```mermaid
flowchart TD
    A[Command ends, agent uploads files to staging] --> B{Does this Attempt still hold authority?}
    B -- no --> R[Refuse. No version is created]
    B -- yes --> K{Which verdict does L1 accept?}
    K -- interrupted by infrastructure --> N[No version. A restart uses the same start]
    K -- failed, timed out or canceled --> S[Save on a side branch]
    K -- succeeded --> D{Is the head revision unchanged?}
    D -- yes --> H[Move the head]
    D -- no --> S
    S --> T[Tell the caller: head did not move]
```

- **Compare the head's revision, not its version ID.** The revision goes up on
  every move. A head that moved away and back is then still seen as moved.
- **The starting version and head revision are fixed once per Job**, when L1
  accepts it. A Restartable successor uses the same start, as captures do today.
- **The version, the ref update, and the accepted completion are one L1
  transaction.** An Attempt lost before completion leaves only staged bytes.
- **The completion digest covers the Workspace ID, starting revision, and returned
  tree.** A replayed completion returns the first receipt and creates no second
  version. The existing replay and removal rules still decide who may replay.
- **A failed return does not block completion.** If the store is full or the
  upload fails, the completion records `return_failed` with a reason and no
  version. The Run keeps its command verdict, and the caller sees that no files
  came back. A failed return is never reported as an empty change.
- **Files that were not accepted are not kept today.** Exec removes its working
  folder when the Attempt ends. If W5 wants recovery, the agent must first copy
  the files into the result folder, which keeps them for up to seven days. That
  copy is also a placement, so removal must delete and attest it.
- A direct File API write has no Attempt. It carries the expected head revision
  and gets a typed conflict if the head moved. Only compute results create side
  branches, because only they would lose finished work.

**Who writes.** Two paths exist and must stay separate:

- A **client** uses its own identity and the public File API.
- A **Node agent** uploads for one Job and one Workspace, under its Attempt
  authority. A Workspace credential is never
  delivered to the workload, not even to a Run with dispatch authority.

**Ownership through L3.** For a Job that L3 dispatches, L1 records L3 as the
originating submitter. The person's identity exists only in L3's trigger record,
so L1 cannot compare it with the Workspace owner, and a field in the Job is not
proof. The owner's client therefore asks L1 directly for a short-lived **use
grant** before it submits the Run. The grant names one Workspace, the starting
revision, and read or write. Only the run ledger may redeem it, once, for one Job.
L3 passes it on and cannot widen it. L1 redeems it in the
transaction that creates the Job and stores the link, so Restartable successors
need no new grant. Replaying the same dispatch key returns the original Job, even
after the grant is used or has expired. W5 owns the shape.

### Losing the control plane: ADR-0003

ADR-0003 says a recovered control plane starts empty or takes a higher authority
generation. For a Workspace, "starts empty" would lose files that exist nowhere
else.

**[PROPOSAL]** Separate content from authority. Content may be exported and
imported. Authority may not. An import always creates a **new** Workspace with a
new ID and no writers, the same way a Custody import creates a new Computer. An
old Attempt cannot write to it, because its Workspace ID does not exist there.
This keeps ADR-0003 as written.

### Deletion and retention: ADR-0002

**[PROPOSAL]** Removal follows the existing pattern:

1. Removal intent is durable. The Workspace enters `removal_pending`. New reads,
   writes, uploads, and placements are refused, and running transfers stop.
2. L1 deletes its own object folder and content rows.
3. Each Node in `workspace_placements` stops the work that uses the copy, deletes
   its cache and working copies, and attests that under a cleanup fence. An
   offline Node keeps the removal pending. A returning Node gets the same order.
4. The operator may waive the proof with the existing `forget --force` meaning.
   The result then stays "unverified" and the deletion order stays in place.

L1 records a placement **before** it sends any byte, so no copy is unknown. The
record alone proves nothing; only the Node's fenced attestation does. Pruning one
version uses the same order for objects that a Node cache no longer needs.

The proof covers copies that wefty made and still controls. It cannot cover a
file that a client downloaded, a branch fetched into a laptop checkout, files
copied into a Computer, or a disk snapshot made by a hosting provider. The
product must say this.

Why no sharing between Workspaces: with a shared store, removing one Workspace
leaves its bytes in place whenever another uses them, and "already have this
object" answers reveal what other Workspaces contain. A per-Workspace store
removes both problems for the price of some disk space. The owner answer on #898
gives the same reason for not deduplicating captures: shared objects are hard to
erase.

Suggested limits, all changeable:

| Item | Default |
| --- | --- |
| Head | Kept until the Workspace is removed |
| Older versions | 30 days, and always the last 20 |
| Side branch | 30 days, listed as unresolved until then |
| Staged upload | 1 hour without progress |
| One Workspace / all Workspaces | 2 GiB / 20 GiB |

At a limit, wefty refuses the new version with a typed error. Staged bytes count
against the limit. wefty never deletes kept versions to make room.

Pruning first marks everything still in use, then deletes the rest. In use means:
kept versions, live uploads, and the starting version of every queued, running,
restartable, or later paused Job. A pruned version keeps its small history record
without its files, so the parent chain stays readable.

**Secrets.** ADR-0002 says secrets end with the work that needed them. Captures
follow that; versions do not. A secret in a returned file would last for weeks.
One rule therefore covers both directions. Filling a Workspace from a checkout and
automatic return both leave out common credential files, such as `.env` and
private keys, by name, even when Git tracks them. wefty lists what it left out, and
the owner can include a named file on purpose. The owner must also be able to purge a
file from every version. If the head contains it, the purge first writes a new
head without it. A purge overrides the retention limits above. It lists every
queued, running, restartable, or paused Job that starts from an affected version,
and completes only after those Jobs have ended or the owner has canceled them.

### Conflicts: ADR-0004

wefty enforces and records; the caller judges.

| | `attach` | `resume` |
| --- | --- | --- |
| Compute | Fresh | The paused compute |
| Starts from | The current head | The version it paused on |
| Version fixed when | L1 accepts the Job | The compute was paused |
| Head moved after that | Keeps its version | Keeps its version |
| Result, if the head moved | Side branch | Side branch |
| Authority | New Attempt and fence | New Attempt and fence, always |

The caller can diff a branch, make it the head with an expected-head check, fork
it, or drop it. wefty never merges, retries onto a new head, or picks a winner.

A handoff names an exact version. If that version is not the head, its result
always goes to a side branch, so old work cannot silently replace newer files.
`resume` continues the logical work from saved files, not a saved process.

`resume` needs a pause feature that wefty does not have. It belongs to W8 and W9.
The first cut supports `attach` only.

### File API: ADR-0006

The File API works while no Node is online, so it must live on the control plane.
ADR-0006 requires every first-party feature to use the public L1 client contract.

**[PROPOSAL]** Put it in `api/openapi/l1-client.v1.json`. L3 and `wefty exec` use
the same routes as any other client. The Node agent's upload is a separate agent
route. W6 owns the exact shapes. The set is: create, list, read, write, delete,
history, diff, branch, fork, and remove. Every write names the expected head
revision.

This gives L1 a larger job. Today it schedules, records, and keeps small result
documents; it would also hold whole file trees. The alternative is L3, where captures live now. That would split the
head update from the Attempt fence across two databases, and L3 would own a
feature that other L1 clients cannot reach. L1 is the better home.

## 5. Relation to what exists

### Exec captures

| | Exec capture today | Workspace version |
| --- | --- | --- |
| Purpose | Send the caller's checkout to one command | Keep files between commands |
| Kept by | The submitter, or L3 for cross-node and Restartable | L1, public contract |
| Life | Ends with the Runs that use it | Retention rules above |
| Comes back | No | Yes, if asked |

**[PROPOSAL]** First slice, W5:

1. The caller names a Workspace and asks for files to be returned. The flag names
   are a W5 decision. Without the flag, `wefty exec` behaves as it does today.
2. The Node builds a directory from the Job's fixed starting version and runs the
   command.
3. After the command's process group ends, the Node compares the directory with
   the starting tree. It uses the capture rules: files in the starting version,
   plus new files that are not ignored, except files that
   the credential rule in section 4 leaves out. It reports how many it skipped.
4. It uploads only missing objects. L1 applies the rules in section 4.
5. The caller sees the version, the changed files, and whether the head moved.

This is a separate exec mode, because a Workspace has files but no Git history.
Ordinary captured exec keeps the caller's base commit and history inside the run.
In Workspace mode the Node makes a private Git repository with one commit of the
starting version. `git status`, `git diff`, and the tree's own `.gitignore` files
then work. A command that needs older commits must use ordinary exec. A new
Workspace is filled from a checkout with the capture's file rules, except files that
the credential rule in section 4 leaves out, and records the source commit as information only.

**wefty never writes returned files into the caller's checkout by itself.** A
command can produce any content, including Git hooks or build scripts. The caller
applies a result with a separate, explicit command. This keeps a fenced agent
from gaining an unfenced way to change its own host (#902).

A process that left the command's process group can still write while files are
read. Captures already retry when files change, then stop with an error. Return
uses the same rule.

### Computers and Storage

A Workspace does not replace a Computer's Storage. Storage is a whole disk, on
one Node, for one Computer. A Workspace is a file tree that any Node can hold.

Files may be copied between them, like today's Seat file copies. After a copy,
the files in the Computer belong to its Storage and its Backups. Removing the
Workspace does not remove them, and wefty must not claim that it does. W10 owns
any closer link.

### Placement

Movable work today has inputs only in the ledger. The definition grows to "the
ledger or a Workspace version". Plain `wefty exec` and anything with a node-local
input stay Pinned. W7 owns the change; W2 only drafts the words.

A Workspace handoff is directed by a person or a caller. It is not automatic
failover, so ADR-0002 still holds.

## 6. What does not travel

- **Tool logins and environment files** ([#1683](https://github.com/Derek-X-Wang/wefty/issues/1683)).
  A command that needs them still needs a Node that has them. An environment file
  travels only when the owner includes it by name.
- **Installed dependencies.** Ignored folders are not returned. Reinstall them,
  or keep them in a node-local cache. W5 settles this.
- **Platform-specific results.** A macOS binary does not run on Linux because its
  file moved.
- **Processes, memory, open connections, and leases.** See the
  [note on moving running work](2026-10-07-moving-running-work.md).

In the #1762 design a Sprite is on-demand compute, not a Node. Its disk is a cache,
and its files count only after a version is committed. This differs from the
[Fly note](2026-10-03-fly-computers.md), which recommended Sprites that register as
Nodes. W9 must settle which one M4 builds. Both agree that L1 never runs on one.

## 7. Deferred

Block devices, NBD and SBD, FUSE and virtio-fs mounts, live migration
([#693](https://github.com/Derek-X-Wang/wefty/issues/693)), automatic merging,
S3 storage, packs, chunked large files, and sharing objects between Workspaces.
Reconsider mounts only if W4 shows that building a directory is too slow.

## 8. What the first build items must prove

| Item | Proof |
| --- | --- |
| W3 | A crash at each step leaves no version with missing objects |
| W3 | Two writers with the same expected head: exactly one moves it |
| W3 | A head that moved away and back is treated as moved |
| W3 | A stale Attempt cannot create a version or move a ref |
| W3 | A replayed completion creates no second version |
| W3 | Pruning during an upload never removes a needed object |
| W3 | After verified removal, no object file, staged upload, or tracked copy remains |
| W3 | `git fsck` accepts the stored objects |
| W4 | Time and disk use to build a directory, cold and warm, on APFS and Linux |
| W4 | A payload cannot change the cache through its working copy |
| W5 | A command that fails, times out, or loses its Lease never moves the head |
| W5 | A Run submitted through L3 cannot use a Workspace without its owner's grant |
| W5 | A restarted Job starts from the same version as its first Attempt |
| W5 | A full store gives `return_failed`, and the Run still completes |
| W5 | Nothing is written to the caller's checkout without an explicit command |

## Owner decisions

Decided by the owner on 2026-12-26. They settle the design for W3. They do not
start W3: the fleet cutover (#1743 and #903) stays first.

1. **L1 holds whole file trees.** Cost: the control plane needs more disk and
   becomes more important to protect.
2. **The first cut has manual export and import only.** The product says clearly
   that it has no automatic backup. Files that were not exported are lost with the
   disk. Scheduled backup to a second machine was not chosen, because it adds
   another copy that deletion must prove.
3. **Each Workspace has separate storage.** It uses more disk but makes deletion
   honest.
4. **Old versions and side branches stay 30 days**, and the last 20 versions always
   stay.
5. **A failed command returns its files on a side branch**, never on the head.
6. **Automatic return refuses likely secret files by name** and lists them. It will
   sometimes refuse a harmless file. Section 4 applies the same rule to
   filling a Workspace from a checkout, and lets the owner include a named file.
7. **Only the owner may write**, and Attempts of Jobs the owner submitted with that
   Workspace named. No sharing between people yet.

## ADR and contract effects

| Document | Effect |
| --- | --- |
| ADR-0001 | None. The store stays on the owner's control plane |
| ADR-0002 | Clarify: a Workspace joins the removal rules, and its files may outlive the work that wrote them |
| ADR-0003 | Clarify: user content may be imported, authority may not |
| ADR-0004 | None |
| ADR-0006 | None. New routes in the public L1 contract |
| v1 design | Needs a dated amendment: L1 also stores Workspace content |
| Exec contract | Changes in W5 only, for the opt-in return |

## Sources

- Repository: ADRs [0001](../adr/)–0006; [exec](../contracts/exec.md);
  [lease, fencing and dispatch](../contracts/lease-fencing-dispatch.md);
  [state machines](../contracts/state-machines.md);
  [run execution context](../contracts/run-execution-context.md).
- Issues: [#693](https://github.com/Derek-X-Wang/wefty/issues/693),
  [#893](https://github.com/Derek-X-Wang/wefty/issues/893),
  [#898](https://github.com/Derek-X-Wang/wefty/issues/898),
  [#902](https://github.com/Derek-X-Wang/wefty/issues/902),
  [#1683](https://github.com/Derek-X-Wang/wefty/issues/1683).
- [`ctxfs` at `8613f2f3`](https://github.com/Derek-X-Wang/ctxfs/tree/8613f2f3538413f181ccd56dd19b7f4102a37dbb).
- Git 2.52: [object format note](https://github.com/git/git/blob/v2.52.0/Documentation/object-format-disclaimer.adoc),
  [hash transition](https://github.com/git/git/blob/v2.52.0/Documentation/technical/hash-function-transition.adoc),
  [`hash-object`](https://github.com/git/git/blob/v2.52.0/Documentation/git-hash-object.adoc),
  [file modes](https://github.com/git/git/blob/v2.52.0/Documentation/git-fast-import.adoc).
- macOS `clonefile(2)` manual page; Linux
  [`ioctl_ficlonerange(2)`](https://github.com/mkerrisk/man-pages/blob/master/man2/ioctl_ficlonerange.2).

**Status:** design only. The store, Node cache, File API, and file return are
NOT-RUN because they do not exist. Linux clone behaviour was read, not tested.
