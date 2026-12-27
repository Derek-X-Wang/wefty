# Wefty

A personal compute fabric: machines the user owns become one tag-routed
cluster that executes AI-agent work and other jobs, with every execution
permanently recorded. Vocabulary ratified 2026-08-11, after the v0.1 dogfood
acceptance.

## Language

### Programs and their executions (L3, the ledger)

**Workflow**:
A stored, versioned, immutable program whose execution drives other runs.
Control flow lives inside the workflow itself, never in the ledger.
_Avoid_: pipeline, DAG, ADW, playbook

**Run**:
One L3-ledgered execution — of a workflow or a non-workflow one-shot job —
with identity, envelopes, gates, logs, and a place in a lineage.
_Avoid_: session, execution, task

**Step**:
A named interval within one run, opened and closed by that run's own
workload. A run's current step is the most recently started step that has not
ended.
_Avoid_: phase, stage, sub-task, child run

**Child run**:
A run dispatched by another run's workload, most often a workflow's, and
recorded as that run's child in the lineage. It is an ordinary run and carries
its own routing tags.
_Avoid_: step, sub-run, sub-task

**Lineage**:
The recorded parent–child tree of runs.
_Avoid_: run tree, hierarchy, chain

**Envelope**:
The typed result a run reports for one of its steps: status, summary,
artifacts, notes for the next agent.
_Avoid_: output, result blob

**Gate**:
A recorded verification verdict, evaluated by the workflow's own code and
stored by the ledger.
_Avoid_: check, test result

**Run mailbox**:
The job-owned directory in which a workload writes its envelopes, step
markers, gate results and result files, and from which the node agent
publishes them to the ledger without requiring the workload to hold or use a credential (the agent publishes with the run token it holds).
_Avoid_: outbox (the agent's own durable evidence outbox), handoff directory
(a different lifecycle), spool, queue, drop box

**Dispatch authority**:
The submitter's declaration, made when a run is created, that this run's
workload dispatches child work. It is what delivers the in-job credentials to
the workload; a run without it reports through its run mailbox and holds none.
_Avoid_: token flag, credential flag, privileged run

**Dispatch hold**:
The run ledger has paused sending runs because the control plane won't
currently admit it; never a property of one run.
_Avoid_: failed run, run hold, dispatch failure, paused run

**Pattern** _(reserved — does not exist yet)_:
A future declarative plan, expressed as data, that the ledger itself would
interpret into runs. Named for what a loom follows. Reserved so it can never
be confused with a workflow, which is executable code.
_Avoid_: calling any future declarative layer a "workflow"

### Installation

**Installation role**:
The explicit choice of which Wefty processes one installation runs.
`control-plane` runs L1, L3, the node agent and the client service. `join`
runs the node agent and client service. An existing plain installation has no
fleet role. Partial participant enrolment never determines a role.
_Avoid_: inferred role, participant role, Node role

### Scheduling and execution (L1, the cluster)

**Read snapshot**:
One coherent view of L1 facts with one pinned clock, used to project a response
or make a decision. Its facts belong to that view alone.
_Avoid_: Storage snapshot, Backup, retained history

**Capability revision**:
A boot-scoped monotonic revision over a node's complete observed capability
set. Only a higher revision can replace the set within that boot session, and a
node starts a new boot session above the highest revision it durably recorded,
so a restart does not replay a revision an operator has already seen.
_Avoid_: capability version, feature flag, health generation

**OCI intent**:
The revisioned node-local operator decision of how the OCI runtime may run:
off, on demand (only while work needs it), or always on. Capability reports
what the node can do now; OCI intent records what the node agent is allowed to
make available. Demand that the node computes never changes it.
_Avoid_: runtime status, capability toggle, autostart preference, demand

**Job**:
The L1 schedulable unit, routed to nodes by subset tag matching.
_Avoid_: task, work item

**Instance key**:
An optional app-chosen name that reserves at most one live Job in the app's
authenticated Fabric identity namespace, or in the authenticated parent Job's
namespace for children. Successive parent attempts share that namespace.
One-shots release it when terminal; services retain it through stopped, failed and removal until cleanup finalizes.
Apps sharing a Fabric identity share a namespace. Computers do not use keys.
_Avoid_: dispatch key (request replay), Computer name, schedule, Slot

**Attempt**:
One node's leased, fenced execution of a job. A job may outlive a lost
attempt; an attempt never outlives its lease.
_Avoid_: try, execution instance

**Restartable**:
Permission for a Job to start a fresh Attempt after infrastructure interruption.
Command failure and cancellation do not grant this permission.
_Avoid_: retry, service restart policy, resumable

**Attempt credential**:
An opaque bearer L1 mints when a node agent claims an attempt and delivers to
the workload. It lets the workload act as a delegate of the job's original
submitter for exactly four things: submit a child job, read its own job,
list or read its children, and cancel a queued one-shot or active process or OCI
one-shot child. It is valid only while that attempt is the job's live attempt
and only from the node holding it.
_Avoid_: attempt token, job token, run token, in-job identity

**Parent job**:
The job whose live attempt submitted another job through its attempt
credential. Recorded on the child together with the parent attempt and the
originating submitter; derived from the credential, never supplied by the
caller. Children are independent jobs at job level, so a retried parent
attempt sees them. Spawn depth counts parent links and is capped.
_Avoid_: lineage, ancestor, owner

**Node**:
A machine running the wefty agent, joined through the fabric, with
control-plane-assigned tags.
_Avoid_: worker, host, machine (in scheduling contexts)

**Node agent generation** _(B1 target; runtime support is planned)_:
One installed incarnation of a Node's node agent, with a distinct identity
and retained executable. Its **primary** role permits new claims; its
**retiring** role permits only finishing work it already holds. One Node has
one primary and may have any number of retiring generations. This term is
separate from a Computer's **Storage generation**.
_Avoid_: unqualified generation, Storage generation, authority generation,
Run, boot session, version (several generations may use the same version)

**Workload**:
What a job asks a node to execute, described by two independent axes:
**kind** — the isolation walls (`process`, `oci`, open for more) — and
**class** — the lifecycle clock (`one-shot`, `service`).
_Avoid_: conflating kind with class; "sandboxed" as a lifecycle word;
treating `service` as a peer noun to Job

**Guardian**:
The agent-owned lifetime boundary for one service or Restartable process
one-shot payload. While alive, it ends the managed runtime after losing the
agent boot session that launched it. For process payloads, this boundary covers
the command's process group; descendants that leave the group are outside it.
_Avoid_: supervisor, babysitter, wrapper, shim

**Desired state**:
The requested lifecycle target for a service job or Computer (`running`,
`stopped`, or `removed`), distinct from the job state that records what the
control plane observes. `removed` is irreversible.
_Avoid_: status, target status

**Service data volume**:
The helper-owned, guest-native `/wefty/service` storage that belongs to one
`class=service` job, survives that job's attempts, and is deleted with that
service-class job.
_Avoid_: working directory, bind mount, container writable layer, shared volume

**Runtime residue**:
Helper-observed OCI state that lacks live runtime authority or legitimate
retention authority and therefore blocks namespace absence and new admission.
An orphaned or anomalous resource remains residue even when its name matches a
wefty-managed prefix.
_Avoid_: all observed inventory, durable data, harmless leftovers

**Durable retained**:
Helper-observed state intentionally preserved by a currently valid ownership
or retention binding, reported separately from runtime residue. Retained state
is auditable but does not by itself block runtime namespace absence.
_Avoid_: ignored residue, projected inventory, leaked data

### Placement and movement

**Movable**:
Work whose placement policy may assign or reassign it to any tag-matching
node because its inputs live entirely in the ledger.
_(Planned)_ An input may also be a Workspace version.
_Avoid_: stateless, floating

**Pinned**:
Work that depends on node-local state (a worktree, a handoff directory) and
therefore carries a node tag. Cross-node child runs hand off through envelopes,
never through local files. _(Planned)_ A Workspace handoff is a second way; work
that also needs node-local state stays Pinned.
_Avoid_: sticky, affinity

**Service binding**:
The current placement relationship between a durable service resource — a
service Job or a Computer — and one Node. It is retained across payload
restarts and admits no cross-node failover.
_Avoid_: pin, affinity, ownership, permanent placement

### Workspaces _(design draft; runtime support is planned)_

**Workspace**:
A named, durable file tree with history, kept by the control plane so that it
can be read and changed while no Node is online. Compute works on a local copy;
the control plane's copy is the authority. It holds files only. Processes, login
state, and credentials are outside it, though a file can contain a secret.
_Avoid_: Storage (a Computer's own disk), worktree or checkout (one local copy),
handoff directory, volume, sandbox

**Workspace version**:
One immutable, complete state of a Workspace's files, with its parent version
and the writer that made it. Removing an old version never changes a newer one.
_Avoid_: snapshot, Backup, Git commit, revision, Storage generation

**Workspace head**:
The one Workspace version that new work starts from by default. Each move raises
its revision, and a writer must name the revision it expects. An Attempt may move
it only while it is the Job's live Attempt.
_Avoid_: latest, main, tip

**Workspace branch**:
A named Workspace version kept beside the head, normally because its writer
succeeded after the head had moved, or because its command failed. wefty never
merges it; the caller makes it the head, copies it to a new Workspace, or drops it.
_Avoid_: conflict copy, Git branch, fork (a new Workspace)

**Attach** _(of a Workspace)_:
To start fresh compute on the current Workspace head. The version is fixed when L1
accepts the Job, and every Attempt of that Job uses it. Say "attach a Workspace"
when the object is not clear: Storage generations and exec captures are also
attached.
_Avoid_: mount, resume, reconnect

**Resume** _(of a Workspace)_:
To continue paused compute on the Workspace version it paused on, under a new
Attempt with fresh authority. If the head has moved, its result becomes a
Workspace branch. A Restartable Job does not resume; it starts a fresh Attempt.
_Avoid_: attach, restart, restore, live migration

**Workspace handoff**:
Moving work between computes by committing a Workspace version and starting fresh
compute from exactly that version, even if the head has moved since. Files move;
processes, logins, Attempts, and authority do not. A person or caller directs it;
it is never automatic failover.
_Avoid_: bare "handoff" where the handoff directory could be meant, migration,
failover, Custody export

A Computer stays Pinned and keeps its own Storage. Files copied from a Workspace
into a Computer belong to that Computer's Storage and Backups, so removing the
Workspace does not remove them.

### Agent computers and storage

**Computer**:
A Pinned unit of compute with a screen and input, which wefty hosts so that
AI agents can do work made for people and work beside a person. Its name,
placement, grants, and Storage persist while it exists, and its Storage keeps
one identity across runtime attempts and image changes. Its settings — Seat
limit, Idle action, and a network with or without internet that is fixed when
it is created — decide whom it holds and how long it lives. Its tenant image
may change without changing the Computer.
_Avoid_: node, machine, VM, container, tenant, service job

**Seat**:
One AI agent's place on a Computer, with its own desktop: screen, input,
user, and folder. The AI agent works it from outside the Computer. A Seat
lives while its AI agent calls, one of its commands runs, or a person drives
its screen; it ends on release, on expiry, or when its Computer restarts, and
its folder goes with it. Seats on one Computer belong to one owner and are
kept apart for order, not as a security wall; the Computer isolation boundary
lies between Computers. A Computer with no Seats is idle.
_Avoid_: lease (an Attempt's lease), session, Take-over session, login, Slot,
the input "seat" of a Wayland desktop

**Seat request**:
An AI agent's ask for one Seat, under one ID from the start that names the
Seat once it is approved. It names its network and one form: any (a Seat on a
shared Computer with room, or a new one), dedicated (a new Computer with a
Seat limit of 1), or by name (a Seat on one existing Computer). It ends with a
Seat or with a refusal and its reason; waiting again by its ID never makes a
second Seat.
_Avoid_: job, claim, booking, reservation, queue entry

**Seat credential**:
The secret wefty gives an AI agent with its Seat. Wefty treats screen input
and Seat calls that carry it as that AI agent's, never as a person's. Its
power to act on the Seat ends when the Seat ends. On one Mac it keeps order
between the AI agent and the owner; it does not prove who acts.
_Avoid_: Seat pass, Seat token, Attempt credential, take-over bearer

**Seat approval**:
The owner's Approve, in a dialog that wefty shows on the AI agent's own
machine, for one Seat request and the network it names. It lasts as long as
that Seat. An approval window is a Seat approval that, for a set time, covers
the requests for its network and the requests without internet. Nothing an
AI agent can run gives a Seat approval.
_Avoid_: grant (a person's take-over right), trust, the harness's approval of a
command, permission

**Seat limit**:
The most Seats a Computer holds at once. A Computer with a Seat limit of 1 is
a dedicated Computer; a higher limit makes it a shared Computer. Its image
sets the highest Seat limit it allows.
_Avoid_: sharing mode, capacity, Slot

**Idle action**:
What wefty does to a Computer that stays idle past its idle wait: delete it
with its Storage (an on-demand Computer), stop it and keep its Storage, or
nothing (an always-on Computer, which keeps the Desired state its owner sets).
The owner's own commands always win over it.
_Avoid_: timeout policy, TTL, keep-alive

**Room**:
The part of a Node's memory for Computers that is still free, counted in
Seats. A Seat takes its share when it starts and gives it back once its
cleanup is confirmed, as far as its Computer's memory limit actually shrinks.
A Seat request that does not fit is refused at once.
_Avoid_: capacity, headroom, Slot, free memory (a measurement)

**Seat log**:
Wefty's own record of events about one Seat: control taken and released, its
coming and actual end, owner actions on its Computer, commands started and
finished, and files copied in or out. It is the same record as that Seat's
take-over audit, it never holds program output, and it outlives its Seat.
_Avoid_: Run log, program output, service logs

**Default Computer image**:
The image that a new on-demand Computer starts from: the newest one when that
Computer is created. Wefty ships one with a desktop, a browser, and the usual
test tools; the owner may set another. A Computer changes its image later only
when its owner says so.
_Avoid_: base image, blessed image, reference image

**Host VM**:
The Linux virtual machine on a macOS Node that holds that Node's OCI
workloads, Computers included. Its OCI intent decides whether it is off, runs
on demand while work needs it, or runs always. It is never a Computer.
_Avoid_: computer VM, Lima instance

**Computer isolation boundary**:
The invariant that a Computer may reach its orchestrator channel, its own
Storage, and its own screen, but never a neighbour's screen, sockets,
processes, or files on the same Node, regardless of owner.
_Avoid_: single-tenant assumption, collision avoidance, owner-based trust,
using screen isolation as the name of the whole boundary

**Crossover**:
An attempt by one Computer to address, observe, or affect another Computer's
screen, sockets, processes, or files. A crossover must be refused, not merely
made unlikely by distinct names.
_Avoid_: collision, cross-talk, neighbour access as an owner exception

**Storage generation**:
One immutable, monotonically identified incarnation of a Computer's persistent
Storage. At most one generation is current, and it is attached only while the
Computer runs. A reset may briefly add a staging generation beside the current
one, an import begins with only a staging generation, and retired generations
are kept until their deletion is verified.
_Avoid_: disk version, volume revision, snapshot, removal generation,
authority generation, Lineage

**Storage operation failure budget**:
The durable bound L1 keeps on a failing Storage operation stage (reset,
restore, clone, Custody import, Backup, grow): an operation ends only after
5 counted failed attempts and 10 minutes since the first, on the L1 clock.
A quarantine ends it at once; a resume deferral is recorded, not counted.
_Avoid_: retry limit, agent bound, attempt counter (the agent keeps none)

**Cleanup owed**:
The end state of a reset or restore that published its new Storage
generation but could not delete the old one within its failure budget. The
Computer is usable on the new generation, held stopped until an explicit
start, and the old generation's bytes stay on the Node until removal deletes
them. It is a data switch that happened, not a failure to switch.
_Avoid_: failed (the old generation is no longer current), wiped, partial
reset, cleanup quarantine (the helper's own refusal receipt)

**Backup**:
An immutable logical cold-copy record of one exact Storage generation, under
wefty's removal responsibility. It outlives explicit pruning of its physical
copy.
_Avoid_: snapshot, image, export, archive, recovery point, Lineage

**Backup copy**:
One wefty-owned physical realization of a Backup on one Node. Today a Backup
has at most one live copy, on its source Node; pruning removes that copy and
leaves the logical Backup with none.
_Avoid_: Backup (the logical record), replica or mirror while at most the source
copy exists, custody export, Lineage

**Storage provenance**:
The immutable recorded source relationships among Storage generations,
Backups, clones, imports, and Custody exports, through which custody taint
follows every descendant.
_Avoid_: Lineage, run lineage, ancestry, parent disk, attachment history

**Custody export**:
The recorded transfer of storage bytes outside wefty ownership, permanently
reducing what removal can prove. Copying chosen files into or out of a Seat is
not a Custody export.
_Avoid_: Backup, managed copy, verified deletion, file copy

### Human take-over

**Take-over session**:
One authenticated, bounded viewing or control connection from a person to a
Seat's screen, or to the screen of a Computer whose image has no Seats,
through the Fabric.
_Avoid_: Run, Seat, login, VNC session, tenant session

**Controller tenure**:
The exclusive, attempt-scoped period in which one Take-over session holds a
Seat's human input path, or the input path of a Computer whose image has no
Seats. While it lasts, wefty refuses that Seat's AI agent screen input.
_Avoid_: grant, control role, lock, idle session

**Friendly name**:
The stable, memorable, wefty-owned name presented as the primary handle for a
Computer connection. It is the Computer name supplied by the operator.
_Avoid_: connect host, hostname, network name, display name

**Network name**:
The network-granted label for one Fabric participant. New participants request
a readable name in the `wefty-` namespace; the network may add a collision
suffix. It is a connection hint, never identity or authority.
_Avoid_: Node ID, Computer name, friendly name, provider domain

**Connect host**:
The raw Fabric-produced address used to reach a published listener. It is a
secondary connection field and never identity, authority, or a primary handle.
Node registration publishes this node's hostname; Computer take-over output
instead shows the remote Computer front door's dialable host-and-port address.
_Avoid_: friendly name, Computer name, Node identity

**Slot**:
One unit of a node's configured admission capacity within one workload
class. A one-shot slot is occupied by a live attempt; a service slot is
occupied by a service binding, and is retained through restart backoff.
Slots have no identity — occupancy is a count, never an assignment, and
there is no slot ID and no slots table. Slots are never shared across
classes.
_Avoid_: lane, pool, worker, CPU, core, Seat, Seat limit, Room, "execution
path" as a countable noun

**Fabric**:
The network seam — transport, identity, naming, provisioning — behind which
Tailscale (or any successor) lives. This word belongs to networking alone.
_Avoid_: reusing "fabric" for compute or scheduling concepts

**Identity subject** _(open question)_:
The person or organization represented by stable Fabric authority. Current
operator policy names people; a personal organization may later become the
durable subject without turning a device into that subject.
_Avoid_: device as person, assuming every future subject is one person
