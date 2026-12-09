package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pdf/boomerangz/internal/config"
	"github.com/pdf/boomerangz/internal/lifecycle"
	"github.com/pdf/boomerangz/internal/policy"
	"github.com/pdf/boomerangz/internal/testutil/zfstest"
	"github.com/pdf/boomerangz/internal/transfer"
	"github.com/pdf/boomerangz/internal/zfs"
)

const (
	reportLineage      = "11111111-1111-4111-8111-111111111111"
	reportInstallation = "22222222-2222-4222-8222-222222222222"
	reportSource       = "tank/data"
	reportDestination  = "backup/data"
	reportRemote       = "home"
	reportCanonical    = "ssh://replicator@backup.example.net:22/backup/data"
)

// memoryZFS is an in-memory pool holding whole datasets. It implements the
// operations a transfer performs and panics on anything else.
type memoryZFS struct {
	zfs.Executor
	mu         sync.Mutex
	inventory  []zfs.Dataset
	identities map[string]zfs.DatasetIdentity
	states     map[string]zfs.State
	// snapshotted records each Snapshot call's datasets, in order.
	snapshotted [][]string
}

func (m *memoryZFS) state(object string) zfs.State {
	dataset, _, _ := strings.Cut(object, "@")
	dataset, _, _ = strings.Cut(dataset, "#")
	return m.states[dataset]
}

func (m *memoryZFS) update(object string, change func(*zfs.State)) {
	dataset, _, _ := strings.Cut(object, "@")
	dataset, _, _ = strings.Cut(dataset, "#")
	state := m.states[dataset]
	change(&state)
	m.states[dataset] = state
}

func (m *memoryZFS) ListDatasets(context.Context) ([]zfs.Dataset, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.inventory), nil
}

func (m *memoryZFS) InspectDatasetIdentity(_ context.Context, dataset string) (zfs.DatasetIdentity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	identity, found := m.identities[dataset]
	if !found {
		return zfs.DatasetIdentity{}, fmt.Errorf("identity absent: %s", dataset)
	}
	return identity, nil
}

func (*memoryZFS) CheckPermissions(context.Context, string, []string) error { return nil }

func (*memoryZFS) GetStoredProperties(context.Context, []string) ([]zfs.Property, error) {
	return nil, nil
}

func (m *memoryZFS) InspectState(_ context.Context, dataset string, recursive bool) (zfs.State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state, found := m.states[dataset]
	if !found {
		return zfs.State{}, fmt.Errorf("dataset absent: %s", dataset)
	}
	if recursive {
		state = mergeStates(state)
		for _, name := range slices.Sorted(maps.Keys(m.states)) {
			if strings.HasPrefix(name, dataset+"/") {
				state = mergeStates(state, m.states[name])
			}
		}
	}
	var cloned zfs.State
	data, err := json.Marshal(state)
	if err == nil {
		err = json.Unmarshal(data, &cloned)
	}
	return cloned, err
}

// mergeStates combines per-dataset states into one, as a recursive inspection
// reports a subtree.
func mergeStates(states ...zfs.State) zfs.State {
	var merged zfs.State
	for _, state := range states {
		merged.Objects = append(merged.Objects, state.Objects...)
		merged.Properties = append(merged.Properties, state.Properties...)
		for name, holds := range state.Holds {
			if merged.Holds == nil {
				merged.Holds = make(map[string][]string)
			}
			merged.Holds[name] = holds
		}
		for name, clones := range state.Clones {
			if merged.Clones == nil {
				merged.Clones = make(map[string][]string)
			}
			merged.Clones[name] = clones
		}
		for name, received := range state.Received {
			if merged.Received == nil {
				merged.Received = make(map[string]map[string]string)
			}
			merged.Received[name] = received
		}
		for name, token := range state.ResumeTokens {
			if merged.ResumeTokens == nil {
				merged.ResumeTokens = make(map[string]string)
			}
			merged.ResumeTokens[name] = token
		}
	}
	return merged
}

// Snapshot creates the snapshot on every named dataset at one new txg.
func (m *memoryZFS) Snapshot(_ context.Context, datasets []string, name string, properties map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var txg uint64
	for _, state := range m.states {
		for _, object := range state.Objects {
			txg = max(txg, object.CreateTXG)
		}
	}
	txg++
	m.snapshotted = append(m.snapshotted, slices.Clone(datasets))
	for i, dataset := range datasets {
		if _, found := m.states[dataset]; !found {
			return fmt.Errorf("dataset absent: %s", dataset)
		}
		full := dataset + "@" + name
		m.update(dataset, func(state *zfs.State) {
			state.Objects = append(state.Objects, zfs.Object{Name: full, Type: "snapshot", GUID: 1000 + 10*txg + uint64(i), CreateTXG: txg})
			for key, value := range properties {
				state.Properties = append(state.Properties, zfs.Property{Dataset: full, Name: key, Value: value, Source: zfs.SourceLocal})
			}
		})
	}
	return nil
}

func (m *memoryZFS) DestroySnapshot(_ context.Context, snapshot string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.state(snapshot).Holds[snapshot]) > 0 {
		return fmt.Errorf("snapshot is held: %s", snapshot)
	}
	m.update(snapshot, func(state *zfs.State) {
		state.Objects = slices.DeleteFunc(state.Objects, func(object zfs.Object) bool { return object.Name == snapshot })
		state.Properties = slices.DeleteFunc(state.Properties, func(row zfs.Property) bool { return row.Dataset == snapshot })
	})
	return nil
}

func (m *memoryZFS) SetProperties(_ context.Context, object string, values map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.update(object, func(state *zfs.State) {
		for key, value := range values {
			state.Properties = slices.DeleteFunc(state.Properties, func(row zfs.Property) bool {
				return row.Dataset == object && row.Name == key && row.Source == zfs.SourceLocal
			})
			state.Properties = append(state.Properties, zfs.Property{Dataset: object, Name: key, Value: value, Source: zfs.SourceLocal})
		}
	})
	return nil
}

func (m *memoryZFS) InheritProperty(_ context.Context, object, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.update(object, func(state *zfs.State) {
		state.Properties = slices.DeleteFunc(state.Properties, func(row zfs.Property) bool { return row.Dataset == object && row.Name == key })
	})
	return nil
}

func (m *memoryZFS) Hold(_ context.Context, tag, snapshot string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.update(snapshot, func(state *zfs.State) {
		if state.Holds == nil {
			state.Holds = make(map[string][]string)
		}
		state.Holds[snapshot] = append(state.Holds[snapshot], tag)
	})
	return nil
}

func (m *memoryZFS) Release(_ context.Context, tag, snapshot string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.update(snapshot, func(state *zfs.State) {
		state.Holds[snapshot] = slices.DeleteFunc(state.Holds[snapshot], func(held string) bool { return held == tag })
	})
	return nil
}

func (m *memoryZFS) Bookmark(_ context.Context, snapshot, bookmark string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, object := range m.state(snapshot).Objects {
		if object.Name == snapshot {
			m.update(snapshot, func(state *zfs.State) {
				state.Objects = append(state.Objects, zfs.Object{Name: bookmark, Type: "bookmark", GUID: object.GUID, CreateTXG: object.CreateTXG})
			})
			return nil
		}
	}
	return fmt.Errorf("snapshot absent: %s", snapshot)
}

func (m *memoryZFS) DestroyBookmark(_ context.Context, bookmark string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.update(bookmark, func(state *zfs.State) {
		state.Objects = slices.DeleteFunc(state.Objects, func(object zfs.Object) bool { return object.Name == bookmark })
	})
	return nil
}

func (*memoryZFS) EstimateSend(context.Context, zfs.SendOptions) (zfs.Estimate, error) {
	return zfs.Estimate{Bytes: 123, Known: true}, nil
}

// addSnapshot creates an owned snapshot of the report source at txg.
func (m *memoryZFS) addSnapshot(t *testing.T, txg uint64) string {
	t.Helper()
	metadata, err := lifecycle.NewMetadata(reportLineage, time.Date(2026, 9, 6, 12, int(txg), 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	name := reportSource + "@" + metadata.Name()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.update(reportSource, func(state *zfs.State) {
		state.Objects = append(state.Objects, zfs.Object{Name: name, Type: "snapshot", GUID: 100 + txg, CreateTXG: txg})
		for key, value := range metadata.Properties() {
			state.Properties = append(state.Properties, zfs.Property{Dataset: name, Name: key, Value: value, Source: zfs.SourceLocal})
		}
	})
	return name
}

// newReportPool returns a pool holding an owned, enabled source with two owned
// snapshots and an empty backup pool.
func newReportPool(t *testing.T) (*memoryZFS, []zfs.Property) {
	t.Helper()
	properties := []zfs.Property{
		{Dataset: reportSource, Name: policy.Namespace + "enabled", Value: "on", Source: zfs.SourceLocal},
		{Dataset: reportSource, Name: policy.Namespace + "incremental", Value: "latest", Source: zfs.SourceLocal},
		{Dataset: reportSource, Name: policy.Namespace + "local", Value: reportDestination, Source: zfs.SourceLocal},
		{Dataset: reportSource, Name: lifecycle.LineageProperty, Value: reportLineage, Source: zfs.SourceLocal},
		{Dataset: reportSource, Name: lifecycle.OwnerProperty, Value: reportInstallation, Source: zfs.SourceLocal},
		{Dataset: reportSource, Name: lifecycle.VersionProperty, Value: "2", Source: zfs.SourceLocal},
	}
	pool := &memoryZFS{
		inventory: []zfs.Dataset{{Name: "tank", Type: zfs.Filesystem}, {Name: reportSource, Type: zfs.Filesystem, EncryptionRoot: "-"}, {Name: "backup", Type: zfs.Filesystem}},
		identities: map[string]zfs.DatasetIdentity{
			"backup": {Name: "backup", Type: zfs.Filesystem, GUID: 10, Pool: "backup", PoolGUID: 11},
		},
		states: map[string]zfs.State{
			reportSource: {Objects: []zfs.Object{{Name: reportSource, Type: "filesystem", GUID: 1, CreateTXG: 1}}, Properties: slices.Clone(properties)},
		},
	}
	pool.addSnapshot(t, 2)
	pool.addSnapshot(t, 4)
	return pool, properties
}

// receive creates the destination dataset if needed and receives snapshot.
func (m *memoryZFS) receive(root string, snapshot zfs.Object) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, found := m.states[root]; !found {
		m.inventory = append(m.inventory, zfs.Dataset{Name: root, Type: zfs.Filesystem, EncryptionRoot: "-"})
		m.identities[root] = zfs.DatasetIdentity{Name: root, Type: zfs.Filesystem, GUID: 20, Pool: "backup", PoolGUID: m.identities["backup"].PoolGUID}
		m.states[root] = zfs.State{Objects: []zfs.Object{{Name: root, Type: "filesystem", GUID: 20, CreateTXG: 20}}}
	}
	m.update(root, func(state *zfs.State) {
		_, component, _ := strings.Cut(snapshot.Name, "@")
		state.Objects = append(state.Objects, zfs.Object{Name: root + "@" + component, Type: "snapshot", GUID: snapshot.GUID, CreateTXG: 20 + snapshot.CreateTXG})
		delete(state.ResumeTokens, root)
	})
}

// memoryStream copies the endpoint snapshot between two memory pools and emits
// one sample before it copies anything, as both real streams do.
type memoryStream struct {
	source      *memoryZFS
	destination *memoryZFS
	fail        error
}

func (s memoryStream) Run(_ context.Context, send zfs.SendOptions, receive zfs.ReceiveOptions, estimate zfs.Estimate, report func(zfs.Progress)) (zfs.Progress, error) {
	if report != nil {
		report(zfs.Progress{Estimate: estimate})
	}
	if s.fail != nil {
		return zfs.Progress{}, s.fail
	}
	s.source.mu.Lock()
	state := s.source.state(reportSource)
	// A resumed send carries only the snapshot its token names.
	var resumed uint64
	if send.ResumeToken != "" {
		token, err := zfs.ParseResumeToken(send.ResumeToken)
		if err != nil {
			s.source.mu.Unlock()
			return zfs.Progress{}, err
		}
		resumed = token.ToGUID
	}
	var endpoint zfs.Object
	for _, object := range state.Objects {
		selected := object.Name == send.Snapshot
		if resumed != 0 {
			selected = object.Type == "snapshot" && object.GUID == resumed
		}
		if selected && object.CreateTXG > endpoint.CreateTXG {
			endpoint = object
		}
	}
	s.source.mu.Unlock()
	if endpoint.Name == "" {
		return zfs.Progress{}, fmt.Errorf("no endpoint for %+v", send)
	}
	s.destination.receive(receive.Root, endpoint)
	return zfs.Progress{Bytes: estimate.Bytes, Estimate: estimate}, nil
}

type memoryRemote struct {
	executor *memoryZFS
	stream   memoryStream
}

func (*memoryRemote) CanonicalTarget() string { return reportCanonical }
func (*memoryRemote) Transport() string       { return "ssh" }
func (r *memoryRemote) Open(context.Context) (openedRemote, error) {
	return openedRemote{mode: "memory", executor: r.executor, stream: r.stream, close: func() error { return nil }}, nil
}

// transitionLog records the job states the daemon logs, in order, and wakes
// a waiter on each one. A state logged with a reason is recorded as
// "state: reason".
type transitionLog struct {
	mu      sync.Mutex
	states  map[string][]string
	changed chan struct{}
}

func (l *transitionLog) Enabled(context.Context, slog.Level) bool { return true }
func (l *transitionLog) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *transitionLog) WithGroup(string) slog.Handler            { return l }
func (l *transitionLog) Handle(_ context.Context, record slog.Record) error {
	if record.Message != "worker state" {
		return nil
	}
	var job, state, reason string
	record.Attrs(func(attr slog.Attr) bool {
		switch attr.Key {
		case "job":
			job = attr.Value.String()
		case "state":
			state = attr.Value.String()
		case "reason":
			reason = attr.Value.String()
		}
		return true
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.states == nil {
		l.states = make(map[string][]string)
	}
	if reason != "" {
		state += ": " + reason
	}
	l.states[job] = append(l.states[job], state)
	if l.changed != nil {
		close(l.changed)
	}
	l.changed = make(chan struct{})
	return nil
}

// waitRun waits for job's states since index from to end in a terminal state
// and returns them.
func (l *transitionLog) waitRun(t *testing.T, job string, from int) []string {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		l.mu.Lock()
		states := slices.Clone(l.states[job][from:])
		if l.changed == nil {
			l.changed = make(chan struct{})
		}
		changed := l.changed
		l.mu.Unlock()
		if index := slices.IndexFunc(states, func(state string) bool {
			state, _, _ = strings.Cut(state, ":")
			return slices.Contains([]string{"succeeded", "failed", "blocked", "waiting-retry", "cancelled"}, state)
		}); index >= 0 {
			return states[:index+1]
		}
		select {
		case <-changed:
		case <-timeout:
			t.Fatalf("job %s did not finish; states %v", job, states)
		}
	}
}

// waitReleased waits until pool has forgotten job. A run reports its last
// transition before the pool releases its ID, and a submission in between
// is refused as a duplicate, so a test that enqueues the same job again after
// seeing it finish waits here first.
func waitReleased(t *testing.T, pool *Pool, job string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		pool.mu.Lock()
		known := pool.known[job]
		pool.mu.Unlock()
		if !known {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pool %s did not release job %s", pool.name, job)
		}
		time.Sleep(time.Millisecond)
	}
}

func (l *transitionLog) count(job string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.states[job])
}

func newReportRuntime(t *testing.T, source *memoryZFS, stream transfer.Stream) (*Runtime, *transitionLog) {
	t.Helper()
	log := &transitionLog{}
	cfg := config.Defaults()
	runtime, err := NewWithLocalStream(cfg, source, reportInstallation, slog.New(log), stream)
	if err != nil {
		t.Fatal(err)
	}
	runtime.delayContext, runtime.delayCancel = context.WithCancel(t.Context())
	if err := runtime.gate.SetEnabled(reportSource, true); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	for _, pool := range []*Pool{runtime.local, runtime.remote} {
		if err := pool.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		cancel()
		runtime.delayCancel()
		runtime.local.Close()
		runtime.remote.Close()
		runtime.local.wait.Wait()
		runtime.remote.wait.Wait()
		runtime.delayWait.Wait()
	})
	return runtime, log
}

func remoteReportRuntime(t *testing.T) (*Runtime, *transitionLog, *memoryZFS, *memoryZFS, policy.Effective) {
	t.Helper()
	source, properties := newReportPool(t)
	properties = append(properties, zfs.Property{Dataset: reportSource, Name: policy.Namespace + "remote", Value: reportRemote, Source: zfs.SourceLocal})
	source.states[reportSource] = zfs.State{Objects: source.states[reportSource].Objects, Properties: append(source.states[reportSource].Properties, properties[len(properties)-1])}
	destination := &memoryZFS{
		inventory: []zfs.Dataset{{Name: "backup", Type: zfs.Filesystem}},
		// Another host's backup pool: same name, its own GUID.
		identities: map[string]zfs.DatasetIdentity{"backup": {Name: "backup", Type: zfs.Filesystem, GUID: 30, Pool: "backup", PoolGUID: 31}},
		states:     map[string]zfs.State{},
	}
	runtime, log := newReportRuntime(t, source, memoryStream{source: source, destination: source})
	runtime.config.Remotes = map[string]config.RemoteConfig{reportRemote: {Transport: "ssh", Root: reportDestination}}
	runtime.remotes[reportRemote] = &memoryRemote{executor: destination, stream: memoryStream{source: source, destination: destination}}
	effective := policy.Resolve(zfs.Dataset{Name: reportSource, Type: zfs.Filesystem, EncryptionRoot: "-"}, nil, properties, map[string]struct{}{reportRemote: {}})
	return runtime, log, source, destination, effective
}

func TestRemoteJobReportsTransferPhases(t *testing.T) {
	t.Parallel()
	runtime, log, _, _, effective := remoteReportRuntime(t)
	job := "remote:" + reportSource + ":" + reportRemote

	if !runtime.enqueueRemote(reportSource, reportRemote, effective, nil) {
		t.Fatal("remote job was not accepted")
	}
	states := log.waitRun(t, job, 0)
	if want := []string{"pending-transfer", "probing", "sending", "verifying", "succeeded"}; !slices.Equal(states, want) {
		t.Fatalf("remote job states = %v, want %v", states, want)
	}

	// The target now holds the newest snapshot. The job probes and succeeds
	// without sending, and says so by never reporting sending.
	waitReleased(t, runtime.remote, job)
	from := log.count(job)
	if !runtime.enqueueRemote(reportSource, reportRemote, effective, nil) {
		t.Fatal("second remote job was not accepted")
	}
	states = log.waitRun(t, job, from)
	if want := []string{"pending-transfer", "probing", "succeeded"}; !slices.Equal(states, want) {
		t.Fatalf("up-to-date remote job states = %v, want %v", states, want)
	}
}

func TestRemoteResumeReportsEachSend(t *testing.T) {
	t.Parallel()
	runtime, log, source, destination, effective := remoteReportRuntime(t)
	job := "remote:" + reportSource + ":" + reportRemote
	road, err := runtime.road(reportSource, reportRemote, effective, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Interrupt a first send to leave the source holding its endpoint and the
	// destination holding a resume token for it.
	interrupted, err := transfer.NewRemote(source, destination, memoryStream{source: source, destination: destination, fail: errors.New("interrupted")}, reportInstallation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := interrupted.Apply(t.Context(), road.request, nil); err == nil {
		t.Fatal("interrupted send succeeded")
	}
	destination.mu.Lock()
	destination.inventory = append(destination.inventory, zfs.Dataset{Name: reportDestination, Type: zfs.Filesystem, EncryptionRoot: "-"})
	destination.identities[reportDestination] = zfs.DatasetIdentity{Name: reportDestination, Type: zfs.Filesystem, GUID: 20, Pool: "backup", PoolGUID: destination.identities["backup"].PoolGUID}
	destination.states[reportDestination] = zfs.State{
		Objects:      []zfs.Object{{Name: reportDestination, Type: "filesystem", GUID: 20, CreateTXG: 20}},
		ResumeTokens: map[string]string{reportDestination: interruptedToken(t, source)},
	}
	destination.mu.Unlock()
	// A newer snapshot appears while the receive is interrupted, so the pass
	// after the resume has something of its own to send.
	source.addSnapshot(t, 10)

	if !runtime.enqueueRemote(reportSource, reportRemote, effective, nil) {
		t.Fatal("remote job was not accepted")
	}
	states := log.waitRun(t, job, 0)
	if want := []string{"pending-transfer", "probing", "sending", "verifying", "sending", "verifying", "succeeded"}; !slices.Equal(states, want) {
		t.Fatalf("resumed remote job states = %v, want %v", states, want)
	}
}

func TestLocalJobReportsPlanningBeforeSending(t *testing.T) {
	t.Parallel()
	source, properties := newReportPool(t)
	runtime, log := newReportRuntime(t, source, memoryStream{source: source, destination: source})
	effective := policy.Resolve(zfs.Dataset{Name: reportSource, Type: zfs.Filesystem, EncryptionRoot: "-"}, nil, properties, nil)
	job := "local:" + reportSource + ":" + reportDestination

	if !runtime.enqueueLocal(reportSource, reportDestination, effective, nil) {
		t.Fatal("local job was not accepted")
	}
	states := log.waitRun(t, job, 0)
	if want := []string{"pending-transfer", "planning", "sending", "verifying", "succeeded"}; !slices.Equal(states, want) {
		t.Fatalf("local job states = %v, want %v", states, want)
	}
}

func TestTransferReporterRecordsProgressUnderSending(t *testing.T) {
	t.Parallel()
	status := NewStatus(time.Now)
	pool, err := newStatusPool("transfer", "local_transfer", 1, 1, status)
	if err != nil {
		t.Fatal(err)
	}
	subscription := subscribe(t, status)
	runtime := &Runtime{status: status, now: time.Now}
	job := Job{ID: "local:tank/data:backup/data", Scope: reportSource, LockKey: "local:backup/data"}
	report := runtime.transferReporter(pool, job)
	sample := func(bytes uint64) {
		report(transfer.Report{Progress: &zfs.Progress{Bytes: bytes, Estimate: zfs.Estimate{Bytes: 9, Known: true}}})
	}
	// waitBytes waits for the newest progress to show bytes; a sample may be
	// read in any order against the transition before it.
	waitBytes := func(bytes uint64) Event {
		t.Helper()
		for {
			update := receive(t, subscription)
			if len(update.State.Jobs) == 1 && update.State.Jobs[0].Bytes == bytes {
				return update.State.Jobs[0]
			}
		}
	}
	report(transfer.Report{Phase: transfer.PhaseSending})
	transitions, _ := collect(t, subscription, 1)
	first := transitions[0]
	if first.State != "sending" || first.Job != job.ID || first.Target != job.LockKey || first.Bytes != 0 || first.Send == 0 {
		t.Fatalf("phase transition = %+v", first)
	}
	sample(7)
	got := waitBytes(7)
	if got.State != "sending" || got.Pool != "transfer" || got.Scope != reportSource || got.Target != job.LockKey || got.TotalBytes != 9 || !got.TotalKnown {
		t.Fatalf("progress = %+v", got)
	}
	// A second stream takes a new send number, and its samples carry it.
	report(transfer.Report{Phase: transfer.PhaseVerifying})
	report(transfer.Report{Phase: transfer.PhaseSending})
	transitions, _ = collect(t, subscription, 2)
	if second := transitions[1]; second.State != "sending" || second.Send <= first.Send {
		t.Fatalf("second sending transition = %+v after %+v", second, first)
	}
	sample(3)
	waitBytes(3)
}

func TestRemoteOnThisHostIsRevalidatedBeforeReceiving(t *testing.T) {
	t.Parallel()
	runtime, log, source, destination, effective := remoteReportRuntime(t)
	// The remote reaches this host's own backup pool, as an SSH remote
	// addressed back at localhost would.
	destination.mu.Lock()
	destination.identities["backup"] = source.identities["backup"]
	destination.mu.Unlock()
	job := "remote:" + reportSource + ":" + reportRemote

	if !runtime.enqueueRemote(reportSource, reportRemote, effective, nil) {
		t.Fatal("remote job was not accepted")
	}
	states := log.waitRun(t, job, 0)
	if last := states[len(states)-1]; !strings.Contains(last, "this host") || slices.Contains(states, "sending") {
		t.Fatalf("a loopback remote was not refused before sending: %v", states)
	}
	destination.mu.Lock()
	_, received := destination.states[reportDestination]
	destination.mu.Unlock()
	if received {
		t.Fatal("the refused remote received a replica")
	}
	runtime.mu.Lock()
	learned := runtime.hostLocal[reportRemote]
	runtime.mu.Unlock()
	if !learned {
		t.Fatal("the daemon did not learn that the remote is on this host")
	}
	// Discovery now checks the remote's replicas as local ones; with nothing
	// to overlap, the next attempt goes ahead marked as validated.
	road, err := runtime.road(reportSource, reportRemote, effective, nil)
	if err != nil || !road.request.HostLocal {
		t.Fatalf("road=%+v err=%v", road.request, err)
	}
	waitReleased(t, runtime.remote, job)
	from := log.count(job)
	if !runtime.enqueueRemote(reportSource, reportRemote, effective, nil) {
		t.Fatal("second remote job was not accepted")
	}
	if states := log.waitRun(t, job, from); states[len(states)-1] != "succeeded" {
		t.Fatalf("revalidated remote job states = %v", states)
	}
}

// interruptedToken is the resume token an interrupted send of the source's
// newest held snapshot leaves on the destination.
func interruptedToken(t *testing.T, source *memoryZFS) string {
	t.Helper()
	source.mu.Lock()
	defer source.mu.Unlock()
	state := source.state(reportSource)
	var endpoint zfs.Object
	for _, object := range state.Objects {
		if object.Type == "snapshot" && len(state.Holds[object.Name]) > 0 && object.CreateTXG > endpoint.CreateTXG {
			endpoint = object
		}
	}
	if endpoint.Name == "" {
		t.Fatal("no held snapshot for the interrupted send")
	}
	return zfstest.ResumeToken(zfstest.ResumeTokenFields{ToGUID: endpoint.GUID, ToName: endpoint.Name})
}
