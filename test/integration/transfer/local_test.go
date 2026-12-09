//go:build integration

package transfer_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pdf/boomerangz/internal/lifecycle"
	"github.com/pdf/boomerangz/internal/policy"
	"github.com/pdf/boomerangz/internal/testutil/zfstest"
	"github.com/pdf/boomerangz/internal/transfer"
	"github.com/pdf/boomerangz/internal/zfs"
)

const interruptedReceiveArgsEnv = "BOOMERANGZ_INTERRUPTED_RECEIVE_ARGS"

type interruptedReceiveStream struct{}

func (interruptedReceiveStream) Run(ctx context.Context, send zfs.SendOptions, receive zfs.ReceiveOptions, estimate zfs.Estimate, report func(zfs.Progress)) (zfs.Progress, error) {
	return zfs.RunPipeline(ctx, send, receive, estimate, report,
		func(ctx context.Context, args []string) *exec.Cmd {
			return exec.CommandContext(ctx, "zfs", args...)
		},
		func(ctx context.Context, args []string) *exec.Cmd {
			encoded, err := json.Marshal(args)
			if err != nil {
				panic(err)
			}
			command := exec.CommandContext(ctx, os.Args[0])
			command.Env = append(os.Environ(), interruptedReceiveArgsEnv+"="+base64.RawStdEncoding.EncodeToString(encoded))
			return command
		},
	)
}

// TestMain doubles as the subprocess boundary for the disposable-guest fault
// test: with BOOMERANGZ_INTERRUPTED_RECEIVE_ARGS set the process is a helper
// receiver rather than a test binary, and never reaches the tests.
func TestMain(m *testing.M) {
	if encoded := os.Getenv(interruptedReceiveArgsEnv); encoded != "" {
		runInterruptedReceiveHelper(encoded)
	}
	os.Exit(m.Run())
}

// runInterruptedReceiveHelper receives a truncated stream and always exits
// non-zero, so that RunPipeline treats the transfer as an interrupted receive.
// It never returns.
func runInterruptedReceiveHelper(encoded string) {
	fail := func(reason any) {
		fmt.Fprintln(os.Stderr, "interrupted receive helper:", reason)
		os.Exit(1)
	}
	raw, err := base64.RawStdEncoding.DecodeString(encoded)
	if err != nil {
		fail(err)
	}
	var args []string
	if err := json.Unmarshal(raw, &args); err != nil {
		fail(err)
	}
	receiver := exec.CommandContext(context.Background(), "zfs", args...)
	input, err := receiver.StdinPipe()
	if err != nil {
		fail(err)
	}
	receiver.Stdout = os.Stdout
	receiver.Stderr = os.Stderr
	if err := receiver.Start(); err != nil {
		fail(err)
	}
	if _, err := io.CopyN(input, os.Stdin, 4*1024*1024); err != nil {
		fail(err)
	}
	if err := input.Close(); err != nil {
		fail(err)
	}
	if err := receiver.Wait(); err == nil {
		fail("truncated receive unexpectedly succeeded")
	}
	os.Exit(1)
}

func TestGuestLocalTransfer(t *testing.T) {
	runID := os.Getenv("BOOMERANGZ_TRANSFER_GUEST_RUN")
	if runID == "" {
		t.Fatal("BOOMERANGZ_TRANSFER_GUEST_RUN is unset: the disposable guest harness did not provide a run ID")
	}
	sourceDevice := os.Getenv("BOOMERANGZ_INTEGRATION_SOURCE_DEVICE")
	destinationDevice := os.Getenv("BOOMERANGZ_INTEGRATION_DESTINATION_DEVICE")
	if sourceDevice == "" || destinationDevice == "" {
		t.Fatal("source and destination test devices are required")
	}
	sourcePool, err := zfstest.VerifyGuestPool(t.Context(), runID, zfstest.SourceDisk, sourceDevice)
	if err != nil {
		t.Fatal(err)
	}
	destinationPool, err := zfstest.VerifyGuestPool(t.Context(), runID, zfstest.DestinationDisk, destinationDevice)
	if err != nil {
		t.Fatal(err)
	}
	// command and request take the running *testing.T rather than closing over
	// the parent's: a helper bound to the parent reports a subtest's failure
	// against the whole test, which is the miscount this split exists to fix.
	command := func(t *testing.T, args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), "zfs", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("guest zfs %s: %v: %s", args[0], err, out)
		}
		return strings.TrimSpace(string(out))
	}
	direct, _ := zfs.NewDirect("zfs")
	stream, _ := zfs.NewLocalStream("zfs")
	const installation = "abcdefab-cdef-4abc-8def-abcdefabcdef"
	engine, _ := transfer.NewLocal(direct, stream, installation)
	snapshots, _ := lifecycle.NewService(direct, installation)
	source := zfstest.PayloadVolume(t, zfstest.FixtureName(sourcePool, "local"), 256, 32)
	suffix := time.Now().UTC().Format("150405")
	latest := destinationPool + "/data/latest-" + suffix
	all := destinationPool + "/data/all-" + suffix
	zfstest.RegisterCleanup(t, latest)
	zfstest.RegisterCleanup(t, all)
	command(t, "set", policy.Namespace+"enabled=on", policy.Namespace+"local="+latest+","+all, source)
	request := func(t *testing.T, root, snapshot string) transfer.Request {
		t.Helper()
		rows, err := direct.GetStoredProperties(t.Context(), []string{source})
		if err != nil {
			t.Fatal(err)
		}
		return transfer.Request{Source: source, DestinationRoot: root, Snapshot: snapshot, Policy: policy.Resolve(zfs.Dataset{Name: source, Type: zfs.Volume, EncryptionRoot: "-"}, nil, rows, nil)}
	}
	now := time.Now().UTC()

	// Most phases below build on the latest/all destinations the bootstrap
	// established, so a failure early in that chain leaves the rest testing
	// nothing - reporting them as red would be noise, not information. chain
	// runs a dependent phase only while its predecessors have passed and marks
	// the remainder skipped. Phases that build their own fixtures use t.Run
	// directly and always report, whatever the chain did.
	chainOK := true
	chain := func(name string, fn func(*testing.T)) {
		if !chainOK {
			t.Run(name, func(t *testing.T) { t.Skip("depends on an earlier phase that failed") })
			return
		}
		chainOK = t.Run(name, fn)
	}
	// Created by incremental-modes, destroyed by bookmark-incremental.
	var last lifecycle.Metadata

	chain("full-bootstrap", func(t *testing.T) {
		first, err := snapshots.CreateSnapshot(t.Context(), source, []string{source}, now.Add(-4*time.Hour), request(t, latest, "").Policy)
		if err != nil {
			t.Fatal(err)
		}
		for _, root := range []string{latest, all} {
			req := request(t, root, source+"@"+first.Name())
			preview, err := engine.Preview(t.Context(), req)
			if err != nil || preview.Mode != "full" {
				t.Fatalf("full preview=%v err=%v", preview, err)
			}
			var bytes uint64
			result, err := engine.Apply(t.Context(), req, func(report transfer.Report) {
				if report.Progress != nil {
					bytes = report.Progress.Bytes
				}
			})
			if err != nil || !result.Verified || bytes == 0 {
				t.Fatalf("full result=%+v err=%v", result, err)
			}
			t.Logf("full bootstrap verified: %s, %d bytes", root, bytes)
		}
	})

	// Self-contained: its own source and destination, independent of the chain.
	t.Run("incremental-all-base-retention", func(t *testing.T) {
		// incremental=all must retain its verified snapshot base across pruning,
		// then rotate that protection only after a newer receive is verified.
		retentionSource := sourcePool + "/data/retention-" + suffix
		retentionDestination := destinationPool + "/data/retention-" + suffix
		command(t, "create", "-u", retentionSource)
		zfstest.RegisterCleanup(t, retentionSource)
		zfstest.RegisterCleanup(t, retentionDestination)
		command(t, "set", policy.Namespace+"enabled=on", policy.Namespace+"local="+retentionDestination, policy.Namespace+"policy=1x5m", retentionSource)
		retentionRequest := func() transfer.Request {
			t.Helper()
			rows, err := direct.GetStoredProperties(t.Context(), []string{retentionSource})
			if err != nil {
				t.Fatal(err)
			}
			effective := policy.Resolve(zfs.Dataset{Name: retentionSource, Type: zfs.Filesystem, EncryptionRoot: "-"}, nil, rows, nil)
			return transfer.Request{Source: retentionSource, DestinationRoot: retentionDestination, Policy: effective}
		}
		retentionPolicy := retentionRequest().Policy
		retentionBase, err := snapshots.CreateSnapshot(t.Context(), retentionSource, []string{retentionSource}, now.Add(-time.Hour), retentionPolicy)
		if err != nil {
			t.Fatal(err)
		}
		retentionResult, err := engine.Apply(t.Context(), retentionRequest(), nil)
		if err != nil || !retentionResult.Verified || retentionResult.Plan.Mode != "full" {
			t.Fatalf("retention bootstrap=%+v err=%v", retentionResult, err)
		}
		retentionNext, err := snapshots.CreateSnapshot(t.Context(), retentionSource, []string{retentionSource}, now, retentionPolicy)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := snapshots.Prune(t.Context(), retentionSource, retentionPolicy, lifecycle.Retention{Dataset: retentionSource, Grid: retentionPolicy.Grid}, true); err != nil {
			t.Fatal(err)
		}
		if err := exec.CommandContext(t.Context(), "zfs", "list", "-H", "-t", "snapshot", retentionSource+"@"+retentionBase.Name()).Run(); err != nil {
			t.Fatal("pruning removed the retained incremental-all base")
		}
		retentionResult, err = engine.Apply(t.Context(), retentionRequest(), nil)
		if err != nil || !retentionResult.Verified || retentionResult.Plan.Mode != "incremental-all" {
			t.Fatalf("retained-base incremental=%+v err=%v", retentionResult, err)
		}
		retentionState, err := direct.InspectState(t.Context(), retentionSource, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(retentionState.Holds[retentionSource+"@"+retentionBase.Name()]) != 0 || len(retentionState.Holds[retentionSource+"@"+retentionNext.Name()]) == 0 {
			t.Fatalf("incremental-all hold did not rotate: %v", retentionState.Holds)
		}
		if _, err := snapshots.Prune(t.Context(), retentionSource, retentionPolicy, lifecycle.Retention{Dataset: retentionSource, Grid: retentionPolicy.Grid}, true); err != nil {
			t.Fatal(err)
		}
		if err := exec.CommandContext(t.Context(), "zfs", "list", "-H", "-t", "snapshot", retentionSource+"@"+retentionBase.Name()).Run(); err == nil {
			t.Fatal("retired incremental-all base remained protected from pruning")
		}
		t.Log("incremental-all base retention and rotation verified across pruning")
	})

	chain("incremental-modes", func(t *testing.T) {
		middle, err := snapshots.CreateSnapshot(t.Context(), source, []string{source}, now.Add(-3*time.Hour), request(t, latest, "").Policy)
		if err != nil {
			t.Fatal(err)
		}
		command(t, "snapshot", source+"@foreign-"+suffix)
		last, err = snapshots.CreateSnapshot(t.Context(), source, []string{source}, now.Add(-2*time.Hour), request(t, latest, "").Policy)
		if err != nil {
			t.Fatal(err)
		}
		command(t, "set", policy.Namespace+"incremental=latest", source)
		result, err := engine.Apply(t.Context(), request(t, latest, ""), nil)
		if err != nil || !result.Verified || result.Plan.Mode != "incremental-latest" {
			t.Fatalf("latest=%+v err=%v", result, err)
		}
		state, err := direct.InspectState(t.Context(), latest, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(lifecycle.Snapshots(state, latest)) != 2 {
			t.Fatal("-i included intermediary snapshots")
		}
		command(t, "set", policy.Namespace+"incremental=all", policy.Namespace+"props=on", policy.Namespace+"set_prop:readonly=on", source)
		result, err = engine.Apply(t.Context(), request(t, all, ""), nil)
		if err != nil || !result.Verified || result.Plan.Mode != "incremental-all" {
			t.Fatalf("all=%+v err=%v", result, err)
		}
		state, err = direct.InspectState(t.Context(), all, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(lifecycle.Snapshots(state, all)) != 4 {
			t.Fatal("-I omitted intermediary snapshots")
		}
		for _, p := range state.Properties {
			if policy.IsPublic(p.Name) {
				t.Fatalf("source public configuration remained effective: %v", p)
			}
		}
		if command(t, "get", "-H", "-o", "value", "readonly", all) != "on" {
			t.Fatal("receive override missing")
		}
		t.Logf("-i/-I, foreign intermediate, namespace isolation and receive override verified; middle=%s", middle.Name())
	})

	chain("bookmark-incremental", func(t *testing.T) {
		// Advance the incremental-all target so it no longer protects last. The
		// latest-only target must then remain able to use its bookmark after that
		// source snapshot is pruned.
		if _, err := snapshots.CreateSnapshot(t.Context(), source, []string{source}, now.Add(-time.Hour), request(t, all, "").Policy); err != nil {
			t.Fatal(err)
		}
		result, err := engine.Apply(t.Context(), request(t, all, ""), nil)
		if err != nil || !result.Verified || result.Plan.Mode != "incremental-all" {
			t.Fatalf("all base rotation=%+v err=%v", result, err)
		}
		if err := direct.DestroySnapshot(t.Context(), source+"@"+last.Name()); err != nil {
			t.Fatal(err)
		}
		command(t, "set", policy.Namespace+"incremental=latest", policy.Namespace+"props=off", source)
		result, err = engine.Apply(t.Context(), request(t, latest, ""), nil)
		if err != nil || !result.Verified || !strings.Contains(result.Plan.Base, "#") {
			t.Fatalf("bookmark=%+v err=%v", result, err)
		}
		t.Log("bookmark-based incremental verified")
	})

	chain("unrelated-destination-refused", func(t *testing.T) {
		// Existing unrelated destination history must be refused without starting send.
		//
		// Preview the identical request before planting that history: an
		// error alone is satisfied by any planner or inventory fault, and
		// only a plan that came back a moment earlier attributes the refusal
		// to the snapshot this phase planted.
		if _, err := snapshots.CreateSnapshot(t.Context(), source, []string{source}, now, request(t, latest, "").Policy); err != nil {
			t.Fatal(err)
		}
		if plan, err := engine.Preview(t.Context(), request(t, latest, "")); err != nil || plan.Mode == "" {
			t.Fatalf("control preview=%+v err=%v", plan, err)
		}
		command(t, "snapshot", latest+"@foreign-destination")
		if plan, err := engine.Preview(t.Context(), request(t, latest, "")); err == nil {
			t.Fatalf("accepted unrelated latest destination snapshot: %+v", plan)
		}
	})

	chain("reseed-recovery", func(t *testing.T) {
		// Model an initial receive that created the exact destination before the
		// source-side binding could be persisted. The explicit reseed path must
		// recover this otherwise-blocked target without disturbing the source or the
		// other configured destination. It depends on the refusal above having
		// left the destination blocked.
		command(t, "inherit", policy.StateNamespace+"target:"+lifecycle.TargetID("local:"+latest), source)
		reseed, err := transfer.NewReseedService(direct, direct, installation)
		if err != nil {
			t.Fatal(err)
		}
		reseedRequest := request(t, latest, "")
		reseedPreview, err := reseed.Plan(t.Context(), reseedRequest)
		if err != nil || reseedPreview.BindingStored || !reseedPreview.DestinationExists || len(reseedPreview.DestinationObjects) == 0 {
			t.Fatalf("reseed preview=%+v err=%v", reseedPreview, err)
		}
		reseedResult, err := reseed.Apply(t.Context(), reseedRequest)
		if err != nil || !reseedResult.Applied {
			t.Fatalf("reseed result=%+v err=%v", reseedResult, err)
		}
		if err := exec.CommandContext(t.Context(), "zfs", "list", "-H", latest).Run(); err == nil {
			t.Fatal("reseed retained mapped destination")
		}
		result, err := engine.Apply(t.Context(), request(t, latest, ""), nil)
		if err != nil || !result.Verified || result.Plan.Mode != "full" {
			t.Fatalf("post-reseed full transfer=%+v err=%v", result, err)
		}
	})

	// Self-contained: each mapping builds its own source tree.
	t.Run("recursive-mapping", func(t *testing.T) {
		// Full recursive package with both native path mapping modes.
		for _, discard := range []string{"first", "all"} {
			t.Run(discard, func(t *testing.T) {
				// Mapping is part of the persistent target binding. Exercise each mapping
				// on a distinct authoritative source root rather than silently rebinding
				// one source when its discard policy changes.
				tree := sourcePool + "/data/tree-" + discard + "-" + suffix
				command(t, "create", "-u", tree)
				command(t, "create", "-u", tree+"/child")
				zfstest.RegisterCleanup(t, tree)
				command(t, "snapshot", "-r", tree+"@foreign-recursive")
				command(t, "set", policy.Namespace+"enabled=on", policy.Namespace+"replicate=on", policy.Namespace+"discard="+discard, policy.Namespace+"local="+destinationPool+"/data", tree)
				rows, err := direct.GetStoredProperties(t.Context(), []string{tree})
				if err != nil {
					t.Fatal(err)
				}
				treePolicy := policy.Resolve(zfs.Dataset{Name: tree, Type: zfs.Filesystem}, nil, rows, nil)
				if _, err := snapshots.CreateSnapshot(t.Context(), tree, zfstest.Subtree(t, tree), now, treePolicy); err != nil {
					t.Fatal(err)
				}
				req := transfer.Request{Source: tree, DestinationRoot: destinationPool + "/data", Policy: treePolicy}
				result, err := engine.Apply(t.Context(), req, nil)
				if err != nil || !result.Verified {
					t.Fatalf("recursive %s=%+v err=%v", discard, result, err)
				}
				t.Logf("recursive %s mapping verified: %s", discard, result.Plan.Destination)
				// The mapped destination is only known once the plan resolves
				// it; discard=first keeps a path component the other mode drops.
				zfstest.RegisterCleanup(t, result.Plan.Destination)
				if _, err := snapshots.CreateSnapshot(t.Context(), tree, zfstest.Subtree(t, tree), now.Add(time.Minute), treePolicy); err != nil {
					t.Fatal(err)
				}
				result, err = engine.Apply(t.Context(), req, nil)
				if err != nil || !result.Verified || result.Plan.Mode != "incremental-all" {
					t.Fatalf("recursive incremental %s=%+v err=%v", discard, result, err)
				}
				// Control arm, as in unrelated-destination-refused above:
				// the same request has to plan cleanly before the foreign
				// snapshot is planted, or the refusal proves only that
				// something went wrong.
				if _, err := snapshots.CreateSnapshot(t.Context(), tree, zfstest.Subtree(t, tree), now.Add(2*time.Minute), treePolicy); err != nil {
					t.Fatal(err)
				}
				if plan, err := engine.Preview(t.Context(), req); err != nil || plan.Mode == "" {
					t.Fatalf("recursive %s control preview=%+v err=%v", discard, plan, err)
				}
				command(t, "snapshot", result.Plan.Destination+"@foreign-destination")
				if plan, err := engine.Preview(t.Context(), req); err == nil {
					t.Fatalf("accepted foreign latest recursive destination snapshot: %+v", plan)
				}
			})
		}
	})

	// Self-contained: its own source tree and receive root.
	t.Run("linux-ancestor-preparation", func(t *testing.T) {
		// Linux cannot rely on delegated mounting. Start from an ordinary destination
		// root whose descendants would be mountable, then verify Boomerangz prepares
		// every implicit -d ancestor as a container and makes the received leaf noauto.
		linuxSource := sourcePool + "/data/linux-" + suffix + "/home/pdf"
		for _, dataset := range []string{strings.TrimSuffix(linuxSource, "/home/pdf"), strings.TrimSuffix(linuxSource, "/pdf"), linuxSource} {
			command(t, "create", "-u", dataset)
		}
		zfstest.RegisterCleanup(t, strings.TrimSuffix(linuxSource, "/home/pdf"))
		linuxRoot := destinationPool + "/data/linux-root-" + suffix
		ordinaryMountpoint := "/mnt/boomerangz-linux-root-" + suffix
		command(t, "create", "-u", "-o", "mountpoint="+ordinaryMountpoint, linuxRoot)
		zfstest.RegisterCleanup(t, linuxRoot)
		command(t, "set", policy.Namespace+"enabled=on", policy.Namespace+"discard=first", policy.Namespace+"local="+linuxRoot, linuxSource)
		rows, err := direct.GetStoredProperties(t.Context(), []string{linuxSource})
		if err != nil {
			t.Fatal(err)
		}
		linuxPolicy := policy.Resolve(zfs.Dataset{Name: linuxSource, Type: zfs.Filesystem, EncryptionRoot: "-"}, nil, rows, nil)
		if _, err := snapshots.CreateSnapshot(t.Context(), linuxSource, []string{linuxSource}, now.Add(3*time.Minute), linuxPolicy); err != nil {
			t.Fatal(err)
		}
		linuxResult, err := engine.Apply(t.Context(), transfer.Request{Source: linuxSource, DestinationRoot: linuxRoot, Policy: linuxPolicy}, nil)
		if err != nil || !linuxResult.Verified {
			t.Fatalf("Linux unmounted bootstrap=%+v err=%v", linuxResult, err)
		}
		if got := command(t, "get", "-H", "-o", "value", "mountpoint", linuxRoot); got != ordinaryMountpoint {
			t.Fatalf("configured receive root mountpoint changed: %s", got)
		}
		for dataset := linuxRoot + "/data"; ; {
			wantCanmount := "noauto"
			if got := command(t, "get", "-H", "-o", "value", "canmount", dataset); got != wantCanmount {
				t.Fatalf("receive dataset %s canmount=%s want=%s", dataset, got, wantCanmount)
			}
			if got := command(t, "get", "-H", "-o", "value", "mounted", dataset); got != "no" {
				t.Fatalf("receive dataset %s mounted=%s", dataset, got)
			}
			if dataset == linuxResult.Plan.Destination {
				break
			}
			remainder := strings.TrimPrefix(linuxResult.Plan.Destination, dataset+"/")
			next, _, _ := strings.Cut(remainder, "/")
			dataset += "/" + next
		}
	})
}

func TestGuestInterruptedTransferRecovery(t *testing.T) {
	runID := os.Getenv("BOOMERANGZ_TRANSFER_GUEST_RUN")
	if runID == "" {
		t.Fatal("BOOMERANGZ_TRANSFER_GUEST_RUN is unset: the disposable guest harness did not provide a run ID")
	}
	sourceDevice := os.Getenv("BOOMERANGZ_INTEGRATION_SOURCE_DEVICE")
	destinationDevice := os.Getenv("BOOMERANGZ_INTEGRATION_DESTINATION_DEVICE")
	if sourceDevice == "" || destinationDevice == "" {
		t.Fatal("source and destination test devices are required")
	}
	sourcePool, err := zfstest.VerifyGuestPool(t.Context(), runID, zfstest.SourceDisk, sourceDevice)
	if err != nil {
		t.Fatal(err)
	}
	destinationPool, err := zfstest.VerifyGuestPool(t.Context(), runID, zfstest.DestinationDisk, destinationDevice)
	if err != nil {
		t.Fatal(err)
	}
	suffix := time.Now().UTC().Format("150405000")
	source := zfstest.PayloadVolume(t, zfstest.FixtureName(sourcePool, "interrupted"), 256, 32)
	direct, err := zfs.NewDirect("zfs")
	if err != nil {
		t.Fatal(err)
	}
	const installation = "abcdefab-cdef-4abc-8def-abcdefabcdef"
	snapshots, err := lifecycle.NewService(direct, installation)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := zfs.NewLocalStream("zfs")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"all", "latest"} {
		t.Run(mode, func(t *testing.T) {
			destination := destinationPool + "/data/interrupted-" + mode + "-" + suffix
			zfstest.RegisterCleanup(t, destination)
			output, err := exec.CommandContext(t.Context(), "zfs", "set", policy.Namespace+"enabled=on", policy.Namespace+"incremental="+mode, policy.Namespace+"local="+destination, source).CombinedOutput()
			if err != nil {
				t.Fatalf("configure source: %v: %s", err, output)
			}
			rows, err := direct.GetStoredProperties(t.Context(), []string{source})
			if err != nil {
				t.Fatal(err)
			}
			effective := policy.Resolve(zfs.Dataset{Name: source, Type: zfs.Volume, EncryptionRoot: "-"}, nil, rows, nil)
			metadata, err := snapshots.CreateSnapshot(t.Context(), source, []string{source}, time.Now().UTC(), effective)
			if err != nil {
				t.Fatal(err)
			}
			request := transfer.Request{Source: source, DestinationRoot: destination, Snapshot: source + "@" + metadata.Name(), Policy: effective}
			interrupted, err := transfer.NewLocal(direct, interruptedReceiveStream{}, installation)
			if err != nil {
				t.Fatal(err)
			}
			result, err := interrupted.Apply(t.Context(), request, nil)
			if err == nil || len(result.ResumeDatasets) != 1 {
				t.Fatalf("interrupted result=%+v err=%v", result, err)
			}

			restarted, err := transfer.NewLocal(direct, stream, installation)
			if err != nil {
				t.Fatal(err)
			}
			recovered, err := restarted.Apply(t.Context(), request, nil)
			// A resumed stream plans again afterwards, so it ends at its newest
			// endpoint; that it resumed is reported on its own.
			if err != nil || !recovered.Verified || !recovered.Resumed {
				t.Fatalf("recovered result=%+v err=%v", recovered, err)
			}
			destinationState, err := direct.InspectState(t.Context(), destination, false)
			if err != nil {
				t.Fatal(err)
			}
			if len(destinationState.ResumeTokens) != 0 {
				t.Fatalf("successful recovery retained resume token: %v", destinationState.ResumeTokens)
			}
			sourceState, err := direct.InspectState(t.Context(), source, false)
			if err != nil {
				t.Fatal(err)
			}
			lineage, err := lifecycle.RootAuthority(sourceState, source, installation)
			if err != nil {
				t.Fatal(err)
			}
			references, err := lifecycle.References(sourceState, source, lineage)
			if err != nil {
				t.Fatal(err)
			}
			target, found, checkpointed, retained := "local:"+destination, false, false, false
			for _, reference := range references {
				if reference.TargetID != lifecycle.TargetID(target) {
					continue
				}
				found = true
				sources, sourcesErr := reference.Sources(sourceState)
				if sourcesErr != nil || len(sources) == 0 {
					t.Fatalf("recovery reference has no sources: %+v err=%v", sources, sourcesErr)
				}
				snapshot := reference.SnapshotName()
				retained = slices.Contains(sourceState.Holds[snapshot], reference.HoldName())
				checkpointed = slices.ContainsFunc(sourceState.Objects, func(object zfs.Object) bool {
					return object.Name == reference.BookmarkName() && object.Type == "bookmark" && object.GUID == sources[0].GUID
				})
			}
			if !found || !checkpointed || retained != (mode == "all") {
				t.Fatalf("unexpected %s recovery reference: found=%t checkpointed=%t retained=%t refs=%+v holds=%v", mode, found, checkpointed, retained, references, sourceState.Holds)
			}
			t.Logf("%s interrupted receive resumed from durable state on %s", mode, destination)
		})
	}
}

// An interrupted receive whose target gains a newer protected endpoint before
// it resumes, as when snapshots keep being taken while the destination is
// unreachable. zfs send -t carries only the snapshot the kernel's token names,
// so the resume must verify that snapshot and leave the newer endpoint to the
// pass after it, rather than expect the newest proof from the resume. The
// unproven case has lost the interrupted snapshot's proof, as a release by an
// earlier version left it, and resumes on the snapshot's lineage metadata.
func TestGuestResumeFollowsItsToken(t *testing.T) {
	runID := os.Getenv("BOOMERANGZ_TRANSFER_GUEST_RUN")
	if runID == "" {
		t.Fatal("BOOMERANGZ_TRANSFER_GUEST_RUN is unset: the disposable guest harness did not provide a run ID")
	}
	sourceDevice := os.Getenv("BOOMERANGZ_INTEGRATION_SOURCE_DEVICE")
	destinationDevice := os.Getenv("BOOMERANGZ_INTEGRATION_DESTINATION_DEVICE")
	if sourceDevice == "" || destinationDevice == "" {
		t.Fatal("source and destination test devices are required")
	}
	sourcePool, err := zfstest.VerifyGuestPool(t.Context(), runID, zfstest.SourceDisk, sourceDevice)
	if err != nil {
		t.Fatal(err)
	}
	destinationPool, err := zfstest.VerifyGuestPool(t.Context(), runID, zfstest.DestinationDisk, destinationDevice)
	if err != nil {
		t.Fatal(err)
	}
	direct, err := zfs.NewDirect("zfs")
	if err != nil {
		t.Fatal(err)
	}
	const installation = "abcdefab-cdef-4abc-8def-abcdefabcdef"
	snapshots, err := lifecycle.NewService(direct, installation)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := zfs.NewLocalStream("zfs")
	if err != nil {
		t.Fatal(err)
	}
	for _, proven := range []bool{true, false} {
		name := map[bool]string{true: "proven", false: "unproven"}[proven]
		t.Run(name, func(t *testing.T) {
			source := zfstest.PayloadVolume(t, zfstest.FixtureName(sourcePool, "resume-token-"+name), 256, 32)
			destination := destinationPool + "/data/resume-token-" + name + "-" + time.Now().UTC().Format("150405000")
			zfstest.RegisterCleanup(t, destination)
			if output, err := exec.CommandContext(t.Context(), "zfs", "set", policy.Namespace+"enabled=on", policy.Namespace+"incremental=all", policy.Namespace+"local="+destination, source).CombinedOutput(); err != nil {
				t.Fatalf("configure source: %v: %s", err, output)
			}
			rows, err := direct.GetStoredProperties(t.Context(), []string{source})
			if err != nil {
				t.Fatal(err)
			}
			effective := policy.Resolve(zfs.Dataset{Name: source, Type: zfs.Volume, EncryptionRoot: "-"}, nil, rows, nil)
			snapshotAt := func(t *testing.T, at time.Time) (string, uint64) {
				t.Helper()
				metadata, err := snapshots.CreateSnapshot(t.Context(), source, []string{source}, at, effective)
				if err != nil {
					t.Fatal(err)
				}
				name := source + "@" + metadata.Name()
				output, err := exec.CommandContext(t.Context(), "zfs", "get", "-H", "-p", "-o", "value", "guid", name).Output()
				if err != nil {
					t.Fatal(err)
				}
				guid, err := strconv.ParseUint(strings.TrimSpace(string(output)), 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				return name, guid
			}
			interruptedSnapshot, interruptedGUID := snapshotAt(t, time.Now().UTC())
			interrupted, err := transfer.NewLocal(direct, interruptedReceiveStream{}, installation)
			if err != nil {
				t.Fatal(err)
			}
			result, err := interrupted.Apply(t.Context(), transfer.Request{Source: source, DestinationRoot: destination, Snapshot: interruptedSnapshot, Policy: effective}, nil)
			if err == nil || len(result.ResumeDatasets) != 1 {
				t.Fatalf("interrupted result=%+v err=%v", result, err)
			}

			// The decoder reads the kernel's own token.
			destinationState, err := direct.InspectState(t.Context(), destination, false)
			if err != nil {
				t.Fatal(err)
			}
			token, err := zfs.ParseResumeToken(destinationState.ResumeTokens[destination])
			if err != nil {
				t.Fatalf("decode kernel resume token %q: %v", destinationState.ResumeTokens[destination], err)
			}
			if token.ToGUID != interruptedGUID || token.ToName != interruptedSnapshot || token.FromGUID != 0 {
				t.Fatalf("kernel resume token=%+v, want a full stream of %s (guid %d)", token, interruptedSnapshot, interruptedGUID)
			}

			// A newer endpoint is protected for the target, as the daemon
			// protects each new snapshot while the destination is unreachable.
			newerSnapshot, _ := snapshotAt(t, time.Now().UTC().Add(time.Second))
			target := "local:" + destination
			if _, err := snapshots.ProtectSet(t.Context(), source, source, []string{newerSnapshot}, target); err != nil {
				t.Fatal(err)
			}
			if !proven {
				sourceState, err := direct.InspectState(t.Context(), source, false)
				if err != nil {
					t.Fatal(err)
				}
				lineage, err := lifecycle.RootAuthority(sourceState, source, installation)
				if err != nil {
					t.Fatal(err)
				}
				references, err := lifecycle.References(sourceState, source, lineage)
				if err != nil {
					t.Fatal(err)
				}
				for _, reference := range references {
					if reference.SnapshotName() == interruptedSnapshot {
						if err := snapshots.ReleaseReference(t.Context(), source, reference); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			restarted, err := transfer.NewLocal(direct, stream, installation)
			if err != nil {
				t.Fatal(err)
			}
			request := transfer.Request{Source: source, DestinationRoot: destination, Snapshot: newerSnapshot, Policy: effective}
			preview, err := restarted.Preview(t.Context(), request)
			if err != nil || preview.Mode != "resume" || preview.Snapshot != interruptedSnapshot || preview.Unproven == proven {
				t.Fatalf("resume preview snapshot=%s mode=%s unproven=%t err=%v", preview.Snapshot, preview.Mode, preview.Unproven, err)
			}
			recovered, err := restarted.Apply(t.Context(), request, nil)
			if err != nil || !recovered.Verified || !recovered.Resumed || recovered.ResumedSnapshot != interruptedSnapshot || recovered.Plan.Snapshot != newerSnapshot {
				t.Fatalf("recovered resumed=%t resumed_snapshot=%s snapshot=%s verified=%t err=%v", recovered.Resumed, recovered.ResumedSnapshot, recovered.Plan.Snapshot, recovered.Verified, err)
			}
			t.Logf("resumed %s from its token, then sent %s", interruptedSnapshot, newerSnapshot)
		})
	}
}
