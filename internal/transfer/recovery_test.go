package transfer

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/pdf/boomerangz/internal/zfs"
)

func TestPendingSetCoalescesNewest(t *testing.T) {
	t.Parallel()
	var pending PendingSet
	target := "ssh://backup.example.net:22/tank/backups"
	older := PendingSnapshot{Name: "tank/data@older", CreateTXG: 10}
	newer := PendingSnapshot{Name: "tank/data@newer", CreateTXG: 20}
	if changed, err := pending.Offer("tank/data", target, older); err != nil || !changed {
		t.Fatalf("offer older changed=%t err=%v", changed, err)
	}
	if changed, err := pending.Offer("tank/data", target, older); err != nil || changed {
		t.Fatalf("duplicate changed=%t err=%v", changed, err)
	}
	if changed, err := pending.Offer("tank/data", target, newer); err != nil || !changed {
		t.Fatalf("offer newer changed=%t err=%v", changed, err)
	}
	if got, exists := pending.Peek("tank/data", target); !exists || got != newer {
		t.Fatalf("pending=%+v exists=%t", got, exists)
	}
	if pending.Complete("tank/data", target, older) || !pending.Complete("tank/data", target, newer) {
		t.Fatal("completion did not compare exact coalesced work")
	}
}

func TestPendingSetTracksQueuedAndInFlightSnapshots(t *testing.T) {
	t.Parallel()
	var pending PendingSet
	target := "ssh://backup.example.net:22/tank/backups"
	older := PendingSnapshot{Name: "tank/data@older", CreateTXG: 10}
	newer := PendingSnapshot{Name: "tank/data@newer", CreateTXG: 20}
	if changed, err := pending.Offer("tank/data", target, older); err != nil || !changed {
		t.Fatalf("offer older changed=%t err=%v", changed, err)
	}
	active, exists := pending.Begin("tank/data", target)
	if !exists || active != older {
		t.Fatalf("active=%+v exists=%t", active, exists)
	}
	result, err := pending.Coalesce("tank/data", target, newer)
	if err != nil || !result.Changed || result.Superseded != older || result.ReleaseSuperseded {
		t.Fatalf("coalesce while active result=%+v err=%v", result, err)
	}
	pending.End("tank/data", target, older, true)
	if got, exists := pending.Peek("tank/data", target); !exists || got != newer {
		t.Fatalf("pending after old completion=%+v exists=%t", got, exists)
	}
	newest := PendingSnapshot{Name: "tank/data@newest", CreateTXG: 30}
	result, err = pending.Coalesce("tank/data", target, newest)
	if err != nil || !result.Changed || result.Superseded != newer || !result.ReleaseSuperseded {
		t.Fatalf("coalesce inactive item result=%+v err=%v", result, err)
	}
}

func TestRetryPolicyIsBoundedAndJittered(t *testing.T) {
	t.Parallel()
	policy := DefaultRetryPolicy()
	for _, tc := range []struct {
		failures int
		random   float64
		want     time.Duration
	}{{1, 0, 4 * time.Second}, {1, 0.5, 5 * time.Second}, {2, 0.5, 10 * time.Second}, {20, 0.5, 5 * time.Minute}} {
		got, err := policy.Delay(tc.failures, tc.random)
		if err != nil || got != tc.want {
			t.Fatalf("delay(%d,%v)=%s err=%v want %s", tc.failures, tc.random, got, err, tc.want)
		}
	}
}

type scriptedApply struct {
	results []Result
	errors  []error
	calls   []Request
}

// Apply reports the phases a real engine would for the scripted result: a
// plan with something to send reports sending, one sample, and verifying.
func (s *scriptedApply) Apply(_ context.Context, request Request, report Reporter) (Result, error) {
	s.calls = append(s.calls, request)
	index := len(s.calls) - 1
	if s.results[index].Plan.Mode != "" && s.results[index].Plan.Mode != "up-to-date" {
		plan := s.results[index].Plan
		report.phase(PhaseSending, &plan)
		report.progress()(zfs.Progress{Bytes: uint64(index)})
		if s.errors[index] == nil {
			report.phase(PhaseVerifying, nil)
		}
	}
	return s.results[index], s.errors[index]
}

type temporaryTestError struct{}

func (temporaryTestError) Error() string   { return "offline" }
func (temporaryTestError) Temporary() bool { return true }

func remoteRecoveryRequest() Request {
	return Request{Source: "tank/data", DestinationRoot: "backup/data", Transport: "ssh", RemoteName: "home", CanonicalTarget: "ssh://backup.example.net:22/backup/data"}
}

func TestRoadwarriorResumesBeforeCoalescedSnapshot(t *testing.T) {
	t.Parallel()
	pending := &PendingSet{}
	request := remoteRecoveryRequest()
	newest := PendingSnapshot{Name: "tank/data@newest", CreateTXG: 20}
	_, _ = pending.Offer(request.Source, request.CanonicalTarget, newest)
	engine := &scriptedApply{
		results: []Result{{Plan: Plan{Source: request.Source, Mode: "resume", Snapshot: "tank/data@held"}, Verified: true}, {Plan: Plan{Source: request.Source, Mode: "incremental-latest", Snapshot: newest.Name}, Verified: true}},
		errors:  []error{nil, nil},
	}
	now := time.Date(2026, 9, 6, 12, 0, 0, 0, time.UTC)
	recovery, err := NewRoadwarrior(engine, request, pending, DefaultRetryPolicy(), func() time.Time { return now }, func() float64 { return 0.5 })
	if err != nil {
		t.Fatal(err)
	}
	var reports []string
	outcome, err := recovery.Reconcile(t.Context(), recordReports(&reports))
	if err != nil || outcome.Status != "succeeded" || len(outcome.Results) != 2 || len(engine.calls) != 2 {
		t.Fatalf("outcome=%+v err=%v calls=%v", outcome, err, engine.calls)
	}
	// Both passes report through the one reporter, in order, so the second
	// send is visible as its own phase rather than as a counter going back.
	if want := []string{"sending", "progress", "verifying", "sending", "progress", "verifying"}; !slices.Equal(reports, want) {
		t.Fatalf("reports = %v, want %v", reports, want)
	}
	if engine.calls[0].Snapshot != newest.Name || engine.calls[1].Snapshot != newest.Name {
		t.Fatalf("coalesced selection was not retained across resume: %v", engine.calls)
	}
	if _, exists := pending.Peek(request.Source, request.CanonicalTarget); exists {
		t.Fatal("verified coalesced work remained pending")
	}
}

func TestRoadwarriorRetriesOnlyTemporaryFailures(t *testing.T) {
	t.Parallel()
	request := remoteRecoveryRequest()
	now := time.Date(2026, 9, 6, 12, 0, 0, 0, time.UTC)
	engine := &scriptedApply{results: []Result{{}}, errors: []error{temporaryTestError{}}}
	recovery, err := NewRoadwarrior(engine, request, nil, DefaultRetryPolicy(), func() time.Time { return now }, func() float64 { return 0.5 })
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := recovery.Reconcile(t.Context(), nil)
	if err == nil || outcome.Status != "waiting-retry" || !outcome.NotBefore.Equal(now.Add(5*time.Second)) {
		t.Fatalf("outcome=%+v err=%v", outcome, err)
	}
	if outcome.Reason != "offline" {
		t.Fatalf("temporary failure did not carry its reason: %+v", outcome)
	}
	// An attempt before the deadline reports no error of its own. It must still
	// name the failure that set the deadline: the daemon keeps only the latest
	// event per job, so a bare status here erases the cause from status output.
	outcome, err = recovery.Reconcile(t.Context(), nil)
	if err != nil || outcome.Status != "waiting-retry" || len(engine.calls) != 1 {
		t.Fatalf("early retry outcome=%+v err=%v calls=%d", outcome, err, len(engine.calls))
	}
	if outcome.Reason != "offline" {
		t.Fatalf("early retry lost the failure reason: %+v", outcome)
	}

	// The caller that owns scheduling reads the deadline rather than running
	// an attempt to be told there is one.
	if !recovery.NotBefore().Equal(now.Add(5 * time.Second)) {
		t.Fatalf("backoff deadline not reported: %s", recovery.NotBefore())
	}

	blocked := &scriptedApply{results: []Result{{}}, errors: []error{errors.New("identity mismatch")}}
	recovery, _ = NewRoadwarrior(blocked, request, nil, DefaultRetryPolicy(), func() time.Time { return now }, func() float64 { return 0.5 })
	outcome, err = recovery.Reconcile(t.Context(), nil)
	if err == nil || outcome.Status != "blocked" || !outcome.NotBefore.IsZero() {
		t.Fatalf("blocked outcome=%+v err=%v", outcome, err)
	}
	// A target that will not be retried has no deadline to wait for.
	if !recovery.NotBefore().IsZero() {
		t.Fatal("a blocked target must not report a retry deadline")
	}
}

// TestRoadwarriorCountsFailedAttempts pins the count status shows beside a
// retry: each attempt that fails in a row adds one, an attempt made before
// the deadline reports the count without adding to it, and a success clears
// it.
func TestRoadwarriorCountsFailedAttempts(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 9, 6, 12, 0, 0, 0, time.UTC)
	engine := &scriptedApply{results: []Result{{}, {}, {}, {}}, errors: []error{temporaryTestError{}, temporaryTestError{}, nil, temporaryTestError{}}}
	recovery, err := NewRoadwarrior(engine, remoteRecoveryRequest(), nil, DefaultRetryPolicy(), func() time.Time { return now }, func() float64 { return 0.5 })
	if err != nil {
		t.Fatal(err)
	}
	for index, want := range []struct {
		status   string
		failures int
		advance  bool
	}{
		{status: "waiting-retry", failures: 1},
		{status: "waiting-retry", failures: 1}, // before the deadline: no attempt
		{status: "waiting-retry", failures: 2, advance: true},
		{status: "succeeded", failures: 0, advance: true},
		{status: "waiting-retry", failures: 1},
	} {
		if want.advance {
			now = recovery.NotBefore()
		}
		outcome, _ := recovery.Reconcile(t.Context(), nil)
		if outcome.Status != want.status || outcome.Failures != want.failures {
			t.Fatalf("attempt %d: status=%q failures=%d, want %q and %d", index+1, outcome.Status, outcome.Failures, want.status, want.failures)
		}
	}
}

// A send cut off mid-stream can leave a resume token for its endpoint, and
// resuming needs that endpoint's recovery reference. Newer work superseding it
// while the destination is unreachable must not release it. An attempt that
// never began sending left nothing to resume, so its endpoint is still
// coalesced away, and a verified transfer clears the mark.
func TestPendingSetKeepsInterruptedEndpointProof(t *testing.T) {
	t.Parallel()
	target := "native://backup.example.net:6943/tank/backups"
	interrupted := PendingSnapshot{Name: "tank/data@interrupted", CreateTXG: 10}
	probed := PendingSnapshot{Name: "tank/data@probed", CreateTXG: 20}
	newest := PendingSnapshot{Name: "tank/data@newest", CreateTXG: 30}
	request := Request{Source: "tank/data"}
	var pending PendingSet
	attempt := func(t *testing.T, result Result) {
		t.Helper()
		_, reserved, err := pending.BeginStreams(request, target)
		if err != nil || len(reserved) != 1 {
			t.Fatalf("reserved=%v err=%v", reserved, err)
		}
		pending.FinishStreams(target, reserved, result)
	}
	if _, err := pending.Offer("tank/data", target, interrupted); err != nil {
		t.Fatal(err)
	}
	attempt(t, Result{Plan: Plan{Source: "tank/data", Snapshot: interrupted.Name}, Streamed: true})
	result, err := pending.Coalesce("tank/data", target, probed)
	if err != nil || !result.Changed || result.Superseded != interrupted || result.ReleaseSuperseded {
		t.Fatalf("superseding an interrupted endpoint result=%+v err=%v, want it kept", result, err)
	}
	attempt(t, Result{Plan: Plan{Source: "tank/data", Snapshot: probed.Name}})
	result, err = pending.Coalesce("tank/data", target, newest)
	if err != nil || result.Superseded != probed || !result.ReleaseSuperseded {
		t.Fatalf("superseding an endpoint that never streamed result=%+v err=%v, want it released", result, err)
	}
	attempt(t, Result{Plan: Plan{Source: "tank/data", Snapshot: newest.Name}, Streamed: true, Verified: true})
	if _, err := pending.Offer("tank/data", target, interrupted); err != nil {
		t.Fatal(err)
	}
	later := PendingSnapshot{Name: "tank/data@later", CreateTXG: 40}
	result, err = pending.Coalesce("tank/data", target, later)
	if err != nil || !result.ReleaseSuperseded {
		t.Fatalf("a verified transfer did not clear the interrupted mark: result=%+v err=%v", result, err)
	}
}
