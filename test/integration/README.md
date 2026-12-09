# Integration suite

Tests that need a real ZFS kernel module: stream formats, resume tokens, holds
and bookmarks, delegation, mount semantics, and process lifecycle. Everything
here runs inside a disposable QEMU guest against pools the harness creates and
destroys.

Run with `make integration-test`. See [AGENTS.md](../../AGENTS.md) for when it
is expected to run and `make integration-test-compile` for the compile-only
check.

## What belongs here

Apply the sizing rule before adding anything: if a fake `zfs.Executor` can
express the behaviour, it belongs in a unit test, not here. A guest boot per
run is the cost, and a test that only asserts what a fake was told to return
proves nothing. `localBackend` in `internal/transfer/local_test.go` is the
established idiom for the unit-test side.

A refusal has to be attributable. Asserting only that an operation returned an
error is satisfied by a system that is broken, misconfigured, or not yet
ready, so pair it with something that discriminates: preview the same request
successfully before planting the condition under test, assert the error text
where the message *is* the behaviour, and check the consequence - that the
dataset really was not created. `TestGuestEncryptedTransfer/key-unavailable`
and `TestGuestAccessControlRefusals` are the models.

## Coverage ledger

One line per behaviour axis, naming what owns it. The axes follow
[ARCHITECTURE.md](../../ARCHITECTURE.md)'s headings, because those are the
axes changes get reviewed against.

**A change that adds, moves, or removes an integration behaviour updates this
ledger in the same change.** It is the answer to "is this tested?", and it is
only worth reading if it is true.

### Snapshot lifecycle and `org.boomerangz:state:*`

| Behaviour | Owned by |
| --- | --- |
| One atomic snapshot over an explicit member set: a root's whole subtree, or the root alone | `TestGuestLifecycle/snapshot-scope` |
| A sparse member set snapshotted atomically, skipping excluded datasets and holes | `TestGuestRootActorScope/members-nest-under-the-root` |
| Reference protect, checkpoint, release; wrong destination GUID refused | `TestGuestLifecycle/reference-checkpoint` |
| Pruning respects foreign holds and the newest snapshot | `TestGuestLifecycle/prune-respects-holds` |
| Adoption after lineage loss, without disturbing descendants | `TestGuestLifecycle/adopt` |
| Clean forgetting one unreachable target: only that target's proofs, holds, bookmarks and binding go, and the other target's state and the snapshots stay | `TestGuestLifecycle/forget-target` |
| Clean clears metadata and preserves snapshots | `TestGuestLifecycle/clean` |
| `dataset adopt` and `dataset clean` over the CLI | `TestGuestLifecycle/cli-adopt-and-clean` (gated on `BOOMERANGZ_LIFECYCLE_GUEST_CLI`) |
| Received-property layering, and which hidden values reach `State.Received` | `TestGuestReceivedPropertyLayers` |
| A root replicated recursively, written back in state format v1, migrated by `migrate.Apply`, and replicated onward incrementally from the endpoint its migrated proof describes | `TestGuestStateMigration` |
| A replica received with `-R` from one installation promoted by `dataset adopt` under another: the source's owner kept as masked provenance, its lineage continued, and the promoted root snapshotting and replicating onward | `TestGuestReplicaPromotion` |
| A root claimed but not yet snapshotted: lineage resumed, foreign claim refused, and a member that sees the root's markers through inheritance gains no state of its own | `TestGuestInterruptedLineageInitialization` |

### Encryption and raw sends

| Behaviour | Owned by |
| --- | --- |
| `raw` defaulted on for a real encryption root; received dataset becomes an encryption root of its own | `TestGuestEncryptedTransfer/raw-forced-for-encryption-root` |
| `replicate=on` refused on an encrypted source without `raw` | `TestGuestEncryptedTransfer/replicate-without-raw-refused` |
| `props=on` without `raw` refused by the planner | `TestGuestEncryptedTransfer/props-without-raw-refused` |
| Raw send succeeds with the key unloaded; the same send without `raw` is refused | `TestGuestEncryptedTransfer/key-unavailable` |
| Data received beneath an encryption root inherits its key | `TestGuestEncryptedTransfer/destination-under-encryption-root` |

The refusals are unit-tested over hand-built `zfs.Dataset` values; what these
add is that ZFS's own `encryptionroot` reaches the guards, so each phase
resolves policy from `ListDatasets` output rather than a literal.

### Property to send/receive mapping

| Behaviour | Owned by |
| --- | --- |
| Full bootstrap to multiple local targets | `TestGuestLocalTransfer/full-bootstrap` |
| `incremental=all` base retention and hold rotation across pruning | `TestGuestLocalTransfer/incremental-all-base-retention` |
| `-i` vs `-I`, foreign intermediates, namespace isolation, receive overrides | `TestGuestLocalTransfer/incremental-modes` |
| Bookmark-based incremental after the source snapshot is pruned | `TestGuestLocalTransfer/bookmark-incremental` |
| Unrelated destination history refused before sending | `TestGuestLocalTransfer/unrelated-destination-refused` |
| Reseed recovery of an otherwise-blocked target | `TestGuestLocalTransfer/reseed-recovery` |
| Members streamed into the root's replica at their root-relative paths under `discard=all`, holes created as placeholders marked `state:placeholder=on` locally while every replica beneath sets it `off`, excluded datasets not sent, one proof per stream and no state on members | `TestGuestRootActorScope/members-nest-under-the-root` |
| One member advancing without disturbing another member's proof | `TestGuestRootActorScope/a-member-advances-alone` |
| A hole included again: its replica replaces the placeholder with real renames, the member beneath moved intact with its history, no placeholder left behind, the replica and the member beneath both carrying a local `state:placeholder=off` | `TestGuestRootActorScope/a-hole-becomes-a-member` |
| Reseed of a root resetting every member's proof and binding, and the next transfer re-bootstrapping every member - the incident root actor scope was designed against | `TestGuestRootActorScope/reseed-resets-every-member` |
| Recursive `replicate` with `discard=first` and `discard=all` mapping | `TestGuestLocalTransfer/recursive-mapping` |
| `replicate=on` turned on for a root that replicated member by member: refused before anything changes with a reseed instruction, and the reseed bootstrapping one recursive stream | `TestGuestReplicateModeSwitch/per-member-to-replicate-needs-a-reseed` |
| `replicate` turned off again: every member continuing incrementally on its own stream from the recursive replica, with no reseed | `TestGuestReplicateModeSwitch/replicate-to-per-member` |
| Linux `canmount=noauto` ancestor preparation under an ordinary receive root | `TestGuestLocalTransfer/linux-ancestor-preparation` |
| Resume after an interrupted receive, for both incremental modes | `TestGuestInterruptedTransferRecovery` |
| A resume finishes the snapshot the kernel's resume token names, decoded from a real token, after a newer endpoint was protected for the target, then sends the newer endpoint - with the interrupted snapshot's proof held, and with it released | `TestGuestResumeFollowsItsToken` |
| A destination exhausted mid-receive, the source recovery state it retains, and the retry once room returns | `TestGuestDestinationExhaustion` |
| Raw delegated ZFS capability floor: send/recv, `-R`, `-p`, resume tokens, holds, bookmarks | `guest/delegated-matrix.sh` |

### Remote transports

| Behaviour | Owned by |
| --- | --- |
| Full bootstrap over `ssh` direct, `ssh-shell` and `native`, with transport recorded in the target binding | `TestGuestSSHTransfer` |
| A remote that receives into this host's own pool refused before anything is received, until the caller has validated it as local | `TestGuestSSHTransfer` |
| Full bootstrap, `-i` vs `-I` with a foreign intermediate, receive overrides and namespace isolation, bookmark base after the source snapshot is pruned, resume after an interrupted receive, unrelated-destination refusal, and reseed recovery through the transport's `zfs.ReseedExecutor` - each run over `local`, `ssh-direct`, `ssh-shell` and `native` | `TestGuestTransportParity/<transport>` |
| Recursive `replicate` with `discard=first` and `discard=all` over each transport: the received subtree, the intermediate receive ancestor prepared remotely, the sibling bases a recursive incremental gathers, and a foreign snapshot on the recursive destination refused | `TestGuestTransportParity/<transport>/recursive-mapping` |
| A replica snapshot destroyed through each transport's `zfs.Destination`, as destination pruning and target retirement do, with a dataset, list, or range name refused, a snapshot on the source pool, outside every remote's scope, refused over each remote, and the next incremental still verifying | `TestGuestTransportParity/<transport>/replica-snapshot-destroyed` |
| Member streams over each transport under `discard=all`: each member at its root-relative path, the hole's placeholder created remotely, a member advancing alone, and the hole's placeholder replaced through the transport's rename once it is included | `TestGuestTransportParity/<transport>/member-streams` |

`TestGuestTransportParity` carries `local` as a control arm rather than as
coverage: the local engine already owns those behaviours in the table above, so
running the identical table over the local transport is what makes a remote
failure attributable to the transport instead of to the test.

### Scheduler and daemon

| Behaviour | Owned by |
| --- | --- |
| One root job snapshotting the root and its member atomically; excluding the member stops its snapshots without marking it inactive; retiring the root clears the whole subtree - checked against the snapshots, marker action, and destroyed snapshots the jobs name | `TestGuestDaemonSchedulingAndRetirement` |
| Independent roots sharing a target: setup serialized while they share a destination ancestor, the held job reporting `waiting-lock`; concurrent once established; a member sent after its root within the root's job; triggering a member names its root | `TestGuestLocalTransferConcurrency` |
| Remote outage: `waiting-retry` with reason retained, pending-snapshot coalescing, reconnection, canonical target identity | `TestGuestRemoteOutageReconnection` |
| A local destination missing `rename` reported in status from its real delegation, account and dataset named, while transfers there go on | `TestGuestDaemonReportsMissingDestinationPermissions` |
| A remote's delegation checked through the endpoint that opens after an outage, over the real transport | `TestGuestRemoteOutageReconnection` |
| Daemon-driven native replication through an imported pairing credential | `TestGuestDaemonNativeReplication` |
| `prune:<dataset>` jobs reaching `succeeded`, and destroying what falls outside the grid | `TestGuestDaemonPruneJob` |
| The destination prune after a transfer keeping the snapshot just received when an older replica snapshot shares its window, leaving nothing written since it, and the next incremental received onto it | `TestGuestDaemonDestinationPruneKeepsReplicaBase` |
| Retry and backoff state sequence, rather than its endpoints | `TestGuestDaemonRemoteBackoff` |
| A receive into the daemon's native listener shown in its status with the sender's host, estimate and bytes so far, once, through a pause long enough for its resume token to look interrupted, and gone when it completes | `TestGuestReceiveStatus/native` |
| A bare `zfs receive -s`, as plain ssh direct mode runs it, found by its resume token: `receiving` while the token moves, `interrupted` once it stops, gone once aborted | `TestGuestReceiveStatus/traced` |
| An `ssh-shell` receive reported to the receiving host's daemon over its control socket | Nothing in the guest: no guest test runs `ssh-shell` beside a daemon. The forwarder and `ReportReceive` are unit-tested against a real control socket in `internal/control` |

### Control plane and packaging

| Behaviour | Owned by |
| --- | --- |
| Daemon control socket lifecycle | `TestGuestDaemonControl` |
| Recovery after an abrupt restart: the restarted snapshot job ends `scheduled` on the adopted snapshot rather than duplicating it | `TestGuestDaemonAbruptRestart` |
| Packaged systemd unit start/reload/stop, not enabled by default, on every target | `guest/installed-system.sh` |
| `pairing create` and `pairing import` run through `sudo` as the remotes guide says, before the first start, leaving the packaged service able to start, serve the listener, and read the imported bundle | `guest/installed-system.sh` |
| AUR recipes built, installed, upgraded with the configuration kept, and removed (`make integration-package-test`) | `targets/cachyos/package.sh` |
| The `.deb` installed from a signed apt repository built by the publishing script; an upgrade across `action_versions` keeping the configuration and naming its notes; remove, purge and reinstall keeping the identity (`make integration-package-test`) | `targets/ubuntu/package.sh` |
| `pairing create` / `import` / `list` / `revoke` against a real listener | `TestGuestPairingLifecycle` |
| A revoked credential refused by the listener, and refused finally rather than as an outage | `TestGuestPairingLifecycle/revoke` |
| `ssh-shell` operations outside `ssh_shell.replication_roots` refused | `TestGuestAccessControlRefusals/operation-outside-replication-roots` |
| A receive root outside `ssh_shell.replication_roots` refused before anything is created | `TestGuestAccessControlRefusals/receive-root-outside-replication-roots` |
| A missing `zfs allow` grant reported with the account, dataset and permissions | `TestGuestAccessControlRefusals/missing-delegation` |
| `dataset list` status classification from real pool state, a descendant reading as a member of its root, inactive datasets hidden unless `--status all`, and a received replica reading as a target | `TestGuestDatasetCLI/list` |
| `dataset inspect` provenance: local authority on the source, and receive isolation plus received state on the replica | `TestGuestDatasetCLI/inspect-source`, `TestGuestDatasetCLI/inspect-received` |
| `dataset reseed` resolving a configured target, destroying the replica, and leaving the source sendable | `TestGuestDatasetCLI/reseed` |
| `dataset abort-receive` listing a real interrupted receive, discarding exactly it with `zfs receive -A`, and leaving the source sendable | `TestGuestAbortReceiveCLI` |
| `identity recover` against owner and lineage markers a real snapshot wrote | `TestGuestIdentityRecoverCLI` |
| A daemon refused when another process already holds the control socket | `TestGuestDaemonSocketContention/live-socket-refused` |
| A second daemon under one configuration refused by the lifecycle lock, without displacing the first | `TestGuestDaemonSocketContention/lock-refuses-second-daemon` |
| A killed daemon's stale socket reclaimed by its replacement | `TestGuestDaemonSocketContention/stale-socket-reclaimed` |
| SIGKILL once a snapshot has committed: metadata intact, lineage adopted on restart | `TestGuestDaemonPowerLoss/snapshot-commit` |
| SIGKILL once a bootstrap receive has committed: target blocks for a reseed, and the reseed recovers it | `TestGuestDaemonPowerLoss/receive-commit` |
| A second installation declining a dataset another owns as a scheduling root | `TestGuestDatasetContention` |
| `config check`, `config show` redaction, and the `status` renderer selection | Unit tests - see "Deliberately not here" |

Chunk letters refer to [design/integration-coverage.md](../../design/integration-coverage.md),
which carries the reasoning behind each gap and the plan for closing it.

### Deliberately not here

Three CLI surfaces were triaged into unit tests rather than covered here,
because no pool can contradict them.

| Behaviour | Owned by |
| --- | --- |
| `config check` counts source files and refuses invalid drop-ins | `TestConfigCheckCountsEverySourceFile`, `TestConfigCheckReportsDropInFailures` |
| `config show` merges drop-ins and redacts listener private keys | `TestConfigShowMergesAndRedactsListenerSecrets` |
| `status` renders JSON whenever its output is not a terminal | `TestStatusRendererSelection`, with the rendering itself in `internal/statusui` |

`config check` and `config show` read configuration files and nothing else.
`status`'s terminal rendering cannot be reached from here at all: the selector
turns on `term.IsTerminal`, and every stage gives the command a pipe.

### Not behaviour tests

Two things in these packages own no axis, and their absence from the ledger
above is deliberate rather than a gap. The transfer package's `TestMain`
doubles as a subprocess boundary: with `BOOMERANGZ_INTERRUPTED_RECEIVE_ARGS`
set the binary is the receiver the interrupted-receive test re-executes to
sever a stream mid-flight, and it never reaches the tests.
`BenchmarkGuestRemoteTransfer` measures remote transfer throughput and runs
only under `BOOMERANGZ_INTEGRATION_MODE=benchmark` via
`make integration-benchmark`, which is a separate mode that skips the test
stages entirely.

## How a run is structured

`host/run.sh` provisions the guest and hands off to `targets/<target>/run.sh`,
which reports the target's kernel and OpenZFS packages and calls
`guest/installed-system.sh`. That installs the packaged assets and calls
`guest/run-common.sh`, which runs the raw capability probe and then each test
binary package-wide, with no name filters: a test added to any package here
runs without editing a runner script. The Ubuntu targets `ubuntu-lts` and
`ubuntu-current` differ only in the image their `config.sh` pins; their
scripts are links into `targets/ubuntu/`.

The `integration` build tag is the gate, and a run ID is an input rather than
an opt-in. A test compiled with the tag fails when the harness has not given
it one, so a stage whose environment wiring broke goes red instead of passing
with everything skipped, and exit status carries the whole signal. Host
protection is unaffected: `zfstest.VerifyGuestPool` checks the guest marker
file, the disk serial and the pool topology before any mutation, and those
layers fail closed. Nothing in the runner needs editing when a test is added,
renamed, moved or deleted.

`BOOMERANGZ_INTEGRATION_STAGES` narrows a run to named stages and
`BOOMERANGZ_INTEGRATION_FILTER` carries a `-test.run` regex into the stages
that remain. Both exist for iteration only: fewer tests ran, and a green
result no longer says which, so a narrowed run says
`PARTIAL RUN - NOT VERIFICATION` at both ends and in each stage summary. See
[AGENTS.md](../../AGENTS.md); an unfiltered run is what "verified" means.

CI runs the suite as parallel shards instead: `BOOMERANGZ_INTEGRATION_SHARD`
names whole stages, takes neither filter, and each shard boots its own guest.
`TestCIShardsCoverEveryStage`, a host-safe test in this directory, requires
the shards in `quality.yml` to run every stage exactly once, so the jobs
together are an unfiltered run. CI gives each guest the runner's 4 vCPUs with
`BOOMERANGZ_GUEST_VCPUS`. A change made only of documentation skips the guest
jobs, as decided by `.github/scripts/guest-suite-needed.sh` and pinned by
`TestGuestSuiteNeeded`; the quality gate accepts that skip and no other.

The harness provisions a guest once and reuses it. After provisioning it
flattens the system image into the image cache, keyed by `host/image-key.sh`:
a digest of the target's `config.sh` and `provision.sh`, and nothing about the
host. The guest boots with the host's CPU, so a target provisions only packages
built for the baseline x86-64 ISA and one image serves every host and CI
runner. The CachyOS target bootstraps the CachyOS keyring from the `cachyos`
repository database over HTTPS and adds only the baseline x86-64 repository,
not the x86-64-v3, x86-64-v4 or Zen 4/5 ones. Its base image is not pinned:
Arch prunes cloud images after about three months, so
`targets/cachyos/resolve-image.sh` takes the newest one on the mirror and
accepts it only when the arch-boxes key, pinned by its primary fingerprint,
signed its checksum. Provisioning runs `pacman -Syu` either way, so a pin
would buy no reproducibility. `TestResolveImage`, host-safe like the shard
tests, pins what the resolver accepts. The Ubuntu targets pin their images,
which Ubuntu keeps. Later runs boot a fresh overlay
of it with a new cloud-init seed, skipping the download and provisioning. A
provisioned image older than a week is rebuilt, so kernel and OpenZFS updates
still arrive; CI keeps the cache between runs and keys it by the week too.

A test that waits for an in-process daemon waits on its status subscription,
through `internal/statuswait`, never by sleeping and re-reading `Status()` or
the pool. The subscription is lossless from the moment it is taken and has
nothing before it, so create the waiter before `Runtime.Run` starts or before
the action it observes, and name repeated occurrences with the cursor a wait
returns rather than by looking back. Wait for the outcome the behaviour is
about with `Outcome`, naming the retries the daemon makes in that scenario, so
any other outcome fails at once.

Assert on what events name, not on moments. A transition carries the identity
it acted on - the snapshot a job created or sent, what a prune destroyed, the
marker action - so sequence facts come from the events alone. When a test does
read the pool, it reads once, then `Settle`s, and classifies each relevant run
by that cursor with `Run.Effects`: a run that reported its outcome has all its
effects in the read, one that started without an outcome may or may not, and
one that had not started has none. Assert only what that implies. Never rely on
a cadence, a grace period, or elapsed time to keep a read ahead of the daemon's
next action. A failed wait lists every transition it received, which is the
first thing to read when one times out.

A test that runs the daemon as a subprocess cannot subscribe before it starts
working, so it waits on the daemon's log instead: `runGuestDaemon` attaches a
`statuswait.Log` as the process's output before starting it, and the log
carries every transition from process start. Wait for readiness on the
`daemon started` line, which follows the control socket being bound, and for
discovery on the first `discovery complete` line. Wait for a job with
`Outcome`, or with `Ended` where the test asserts which outcome it reached, and
name the second occurrence of a transition by the cursor the first wait
returned. Then make each control-plane or pool assertion as one read. A wait
fails at once when the daemon exits, and when the log holds a `status log
dropped transitions` line anywhere, since nothing counted past a gap can be
trusted; a failed wait lists every line the log decoded. Never poll `boomerangz
status` or the pool, and never sleep to let the daemon get ahead or fall
quiet: "nothing else happened" is the outcome of the job that would have done
it.
