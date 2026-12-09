package transfer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pdf/boomerangz/internal/lifecycle"
	"github.com/pdf/boomerangz/internal/policy"
	"github.com/pdf/boomerangz/internal/testutil/zfstest"
	"github.com/pdf/boomerangz/internal/zfs"
)

type localBackend struct {
	zfs.Executor
	inventory   []zfs.Dataset
	source      zfs.State
	destination zfs.State
	destExists  bool
	identity    *zfs.DatasetIdentity
	identities  map[string]zfs.DatasetIdentity
	writes      []string
	checks      map[string][]string
	checkErr    error
	afterSet    func()
	// beforeSend runs once, when the stream's send is estimated.
	beforeSend func()
	// inspections records every InspectState call as dataset, recursive.
	inspections []string
	// poolGUID distinguishes another host's backup pool; zero is this host's.
	poolGUID uint64
}

func (b *localBackend) pool() uint64 {
	if b.poolGUID != 0 {
		return b.poolGUID
	}
	return 11
}

func cloneState(state zfs.State) (zfs.State, error) {
	var cloned zfs.State
	data, err := json.Marshal(state)
	if err == nil {
		err = json.Unmarshal(data, &cloned)
	}
	return cloned, err
}

func (b *localBackend) ListDatasets(context.Context) ([]zfs.Dataset, error) {
	return slices.Clone(b.inventory), nil
}

func (b *localBackend) InspectState(_ context.Context, dataset string, recursive bool) (zfs.State, error) {
	b.inspections = append(b.inspections, fmt.Sprintf("%s %t", dataset, recursive))
	if dataset == "tank/data" {
		return cloneState(b.source)
	}
	if dataset == "backup/data" && b.destExists {
		return cloneState(b.destination)
	}
	// Any other dataset the inventory holds exists as an empty filesystem, as
	// a real pool would report it.
	for _, existing := range b.inventory {
		if existing.Name == dataset {
			return zfs.State{Objects: []zfs.Object{{Name: dataset, Type: string(existing.Type), GUID: 1}}}, nil
		}
	}
	return zfs.State{}, fmt.Errorf("dataset absent")
}

func (b *localBackend) InspectDatasetIdentity(_ context.Context, dataset string) (zfs.DatasetIdentity, error) {
	if identity, found := b.identities[dataset]; found {
		return identity, nil
	}
	if b.identity != nil && b.identity.Name == dataset {
		return *b.identity, nil
	}
	switch dataset {
	case "backup":
		return zfs.DatasetIdentity{Name: dataset, Type: zfs.Filesystem, GUID: 10, Pool: "backup", PoolGUID: b.pool()}, nil
	case "backup/data":
		if b.destExists {
			return zfs.DatasetIdentity{Name: dataset, Type: zfs.Filesystem, GUID: 20, Pool: "backup", PoolGUID: b.pool()}, nil
		}
	}
	return zfs.DatasetIdentity{}, fmt.Errorf("identity absent")
}

func (b *localBackend) CheckPermissions(_ context.Context, dataset string, permissions []string) error {
	if b.checks == nil {
		b.checks = make(map[string][]string)
	}
	b.checks[dataset] = slices.Clone(permissions)
	return b.checkErr
}

func (b *localBackend) GetStoredProperties(_ context.Context, _ []string) ([]zfs.Property, error) {
	return nil, nil
}

func (b *localBackend) SetProperties(_ context.Context, object string, values map[string]string) error {
	state := &b.source
	if strings.HasPrefix(object, "backup/data") {
		state = &b.destination
	}
	for key, value := range values {
		state.Properties = slices.DeleteFunc(state.Properties, func(row zfs.Property) bool {
			return row.Dataset == object && row.Name == key && row.Source == zfs.SourceLocal
		})
		state.Properties = append(state.Properties, zfs.Property{Dataset: object, Name: key, Value: value, Source: zfs.SourceLocal})
		b.writes = append(b.writes, "set "+object+" "+key)
	}
	if b.afterSet != nil {
		after := b.afterSet
		b.afterSet = nil
		after()
	}
	return nil
}

func (b *localBackend) InheritProperty(_ context.Context, object, key string) error {
	state := &b.source
	if strings.HasPrefix(object, "backup") {
		state = &b.destination
	}
	state.Properties = slices.DeleteFunc(state.Properties, func(row zfs.Property) bool { return row.Dataset == object && row.Name == key })
	b.writes = append(b.writes, "inherit "+object+" "+key)
	return nil
}

func (b *localBackend) AbortReceive(_ context.Context, dataset string) error {
	delete(b.destination.ResumeTokens, dataset)
	b.writes = append(b.writes, "abort "+dataset)
	return nil
}

func (b *localBackend) DestroyDataset(_ context.Context, dataset string, recursive bool) error {
	if dataset != "backup/data" || !recursive {
		return fmt.Errorf("unexpected destroy request")
	}
	b.destExists = false
	b.inventory = slices.DeleteFunc(b.inventory, func(item zfs.Dataset) bool { return item.Name == dataset || strings.HasPrefix(item.Name, dataset+"/") })
	b.destination = zfs.State{}
	b.writes = append(b.writes, "destroy-dataset "+dataset)
	return nil
}

func (b *localBackend) Hold(_ context.Context, tag, snapshot string) error {
	if b.source.Holds == nil {
		b.source.Holds = make(map[string][]string)
	}
	b.source.Holds[snapshot] = append(b.source.Holds[snapshot], tag)
	b.writes = append(b.writes, "hold "+snapshot)
	return nil
}

func (b *localBackend) Release(_ context.Context, tag, snapshot string) error {
	b.source.Holds[snapshot] = slices.Delete(b.source.Holds[snapshot], slices.Index(b.source.Holds[snapshot], tag), slices.Index(b.source.Holds[snapshot], tag)+1)
	b.writes = append(b.writes, "release "+snapshot)
	return nil
}

func (b *localBackend) Bookmark(_ context.Context, snapshot, bookmark string) error {
	for _, object := range b.source.Objects {
		if object.Name == snapshot {
			b.source.Objects = append(b.source.Objects, zfs.Object{Name: bookmark, Type: "bookmark", GUID: object.GUID, CreateTXG: object.CreateTXG})
			b.writes = append(b.writes, "bookmark "+bookmark)
			return nil
		}
	}
	return fmt.Errorf("snapshot absent")
}

func (b *localBackend) DestroyBookmark(_ context.Context, bookmark string) error {
	b.source.Objects = slices.DeleteFunc(b.source.Objects, func(object zfs.Object) bool { return object.Name == bookmark })
	b.writes = append(b.writes, "destroy "+bookmark)
	return nil
}

func (b *localBackend) EstimateSend(context.Context, zfs.SendOptions) (zfs.Estimate, error) {
	if b.beforeSend != nil {
		before := b.beforeSend
		b.beforeSend = nil
		before()
	}
	return zfs.Estimate{Bytes: 123}, nil
}

// intermediateStream receives what send -I would carry: every snapshot of the
// source between the base and the endpoint that exists when the send runs.
type intermediateStream struct{ backend *localBackend }

func (s intermediateStream) Run(_ context.Context, send zfs.SendOptions, receive zfs.ReceiveOptions, estimate zfs.Estimate, _ func(zfs.Progress)) (zfs.Progress, error) {
	s.backend.writes = append(s.backend.writes, "stream")
	objects := objectMap(s.backend.source)
	base, endpoint := objects[send.Base], objects[send.Snapshot]
	for _, object := range s.backend.source.Objects {
		if object.Type != "snapshot" || object.CreateTXG <= base.CreateTXG || object.CreateTXG > endpoint.CreateTXG {
			continue
		}
		received := receive.Root + strings.TrimPrefix(object.Name, send.Source)
		s.backend.destination.Objects = append(s.backend.destination.Objects, zfs.Object{Name: received, Type: "snapshot", GUID: object.GUID, CreateTXG: 200 + object.CreateTXG})
		for _, property := range s.backend.source.Properties {
			if property.Dataset == object.Name {
				property.Dataset = received
				s.backend.destination.Properties = append(s.backend.destination.Properties, property)
			}
		}
	}
	return zfs.Progress{Bytes: estimate.Bytes}, nil
}

type localTestStream struct {
	backend *localBackend
	fail    bool
}

type remoteTestStream struct {
	source      *localBackend
	destination *localBackend
}

func (s remoteTestStream) Run(_ context.Context, send zfs.SendOptions, receive zfs.ReceiveOptions, estimate zfs.Estimate, _ func(zfs.Progress)) (zfs.Progress, error) {
	var endpoint zfs.Object
	for _, object := range s.source.source.Objects {
		if object.Name == send.Snapshot {
			endpoint = object
		}
	}
	component := strings.TrimPrefix(endpoint.Name, "tank/data@")
	s.destination.destExists = true
	if !slices.ContainsFunc(s.destination.inventory, func(dataset zfs.Dataset) bool { return dataset.Name == "backup/data" }) {
		s.destination.inventory = append(s.destination.inventory, zfs.Dataset{Name: "backup/data", Type: zfs.Filesystem, EncryptionRoot: "-"})
	}
	s.destination.destination = zfs.State{Objects: []zfs.Object{
		{Name: receive.Root, Type: "filesystem", GUID: 20, CreateTXG: 20},
		{Name: receive.Root + "@" + component, Type: "snapshot", GUID: endpoint.GUID, CreateTXG: 21},
	}}
	return zfs.Progress{Bytes: estimate.Bytes}, nil
}

func (s localTestStream) Run(_ context.Context, send zfs.SendOptions, receive zfs.ReceiveOptions, estimate zfs.Estimate, report func(zfs.Progress)) (zfs.Progress, error) {
	s.backend.writes = append(s.backend.writes, "stream")
	if report != nil {
		report(zfs.Progress{Estimate: estimate})
	}
	if s.fail {
		return zfs.Progress{}, errors.New("injected receiver failure")
	}
	// A resumed send carries only the snapshot its token names, as zfs send -t
	// does.
	var resumed uint64
	if send.ResumeToken != "" {
		token, err := zfs.ParseResumeToken(send.ResumeToken)
		if err != nil {
			return zfs.Progress{}, err
		}
		resumed = token.ToGUID
	}
	var endpoint zfs.Object
	for _, object := range s.backend.source.Objects {
		selected := object.Name == send.Snapshot
		if resumed != 0 {
			selected = object.Type == "snapshot" && object.GUID == resumed
		}
		if selected && object.CreateTXG > endpoint.CreateTXG {
			endpoint = object
		}
	}
	component := strings.TrimPrefix(endpoint.Name, "tank/data@")
	s.backend.destExists = true
	if !slices.ContainsFunc(s.backend.inventory, func(dataset zfs.Dataset) bool { return dataset.Name == "backup/data" }) {
		s.backend.inventory = append(s.backend.inventory, zfs.Dataset{Name: "backup/data", Type: zfs.Filesystem, EncryptionRoot: "-"})
	}
	s.backend.destination = zfs.State{Objects: []zfs.Object{
		{Name: receive.Root, Type: "filesystem", GUID: 20, CreateTXG: 20},
		{Name: receive.Root + "@" + component, Type: "snapshot", GUID: endpoint.GUID, CreateTXG: 21},
	}}
	return zfs.Progress{Bytes: estimate.Bytes}, nil
}

func TestApplyResumesHeldReceiveAfterRestart(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	request.Policy.Incremental = "latest"
	failed, err := NewLocal(backend, localTestStream{backend: backend, fail: true}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := failed.Apply(t.Context(), request, nil); err == nil {
		t.Fatal("initial interrupted transfer succeeded")
	}
	backend.destExists = true
	backend.inventory = append(backend.inventory, zfs.Dataset{Name: "backup/data", Type: zfs.Filesystem, EncryptionRoot: "-"})
	backend.destination = zfs.State{
		Objects:      []zfs.Object{{Name: "backup/data", Type: "filesystem", GUID: 20, CreateTXG: 20}},
		ResumeTokens: map[string]string{"backup/data": resumeTokenFor(t, backend.source, request.Source)},
	}

	// A new engine instance proves recovery is reconstructed from ZFS state,
	// rather than retained process memory.
	restarted, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := restarted.Preview(t.Context(), request)
	if err != nil || preview.Mode != "resume" || preview.Send.ResumeToken != backend.destination.ResumeTokens["backup/data"] {
		t.Fatalf("preview=%+v err=%v", preview, err)
	}
	// The resumed receive was already the newest endpoint, so the replanning
	// pass that follows a resume finds the target up to date.
	result, err := restarted.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified || !result.Resumed || result.ResumedSnapshot != preview.Snapshot || result.Plan.Mode != "up-to-date" {
		t.Fatalf("result=%+v err=%v writes=%v", result, err, backend.writes)
	}
	if len(backend.source.Holds[result.Plan.Snapshot]) != 0 {
		t.Fatal("verified resume retained source hold")
	}
}

func TestApplyResumeSelectsEndpointProofAheadOfHeldIncrementalBase(t *testing.T) {
	t.Parallel()
	request, view := testFixture(t)
	addDestinationBase(&view)
	backend := &localBackend{inventory: slices.Clone(view.Inventory), source: view.Source, destination: view.Destination, destExists: true}
	failed, err := NewLocal(backend, localTestStream{backend: backend, fail: true}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := failed.Apply(t.Context(), request, nil); err == nil {
		t.Fatal("initial incremental transfer succeeded")
	}
	if len(backend.source.Holds) < 2 {
		t.Fatalf("incremental endpoint and base were not both held: %v", backend.source.Holds)
	}
	backend.destination.ResumeTokens = map[string]string{"backup/data": resumeTokenFor(t, backend.source, view.Source.Objects[2].Name)}
	restarted, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	result, err := restarted.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified || !result.Resumed || result.ResumedSnapshot != view.Source.Objects[2].Name || result.Plan.Mode != "up-to-date" {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestRemoteApplyKeepsSourceAndDestinationExecutorsSeparate(t *testing.T) {
	t.Parallel()
	source, request := newLocalBackend(t)
	destination := &localBackend{poolGUID: 12, inventory: []zfs.Dataset{{Name: "backup", Type: zfs.Filesystem, EncryptionRoot: "-"}}}
	request.Transport = "ssh"
	request.RemoteName = "home"
	request.CanonicalTarget = "ssh://replicator@backup.example.net:22/backup/data"
	request.Policy.Remote = []string{"home"}
	engine, err := NewRemote(source, destination, remoteTestStream{source: source, destination: destination}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified || result.Plan.TargetBinding.Transport != "ssh" {
		t.Fatalf("result=%+v err=%v source writes=%v destination writes=%v", result, err, source.writes, destination.writes)
	}
	if !slices.ContainsFunc(source.writes, func(write string) bool { return strings.Contains(write, targetBindingPrefix) }) {
		t.Fatal("source-side target binding was not persisted locally")
	}
	if !slices.ContainsFunc(destination.writes, func(write string) bool { return strings.HasPrefix(write, "set backup/data") }) {
		t.Fatal("destination reconciliation did not use the remote executor")
	}
}

func TestRemoteMissingDestinationAnchorIsRetryable(t *testing.T) {
	t.Parallel()
	source, request := newLocalBackend(t)
	destination := &localBackend{}
	request.Transport = "ssh"
	request.RemoteName = "home"
	request.CanonicalTarget = "ssh://replicator@backup.example.net:22/backup/data"
	request.Policy.Remote = []string{"home"}
	engine, err := NewRemote(source, destination, remoteTestStream{source: source, destination: destination}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	_, err = engine.Preview(t.Context(), request)
	var temporary interface{ Temporary() bool }
	if !errors.As(err, &temporary) || !temporary.Temporary() {
		t.Fatalf("missing remote destination anchor was not retryable: %v", err)
	}
}

func newLocalBackend(t *testing.T) (*localBackend, Request) {
	t.Helper()
	request, view := testFixture(t)
	return &localBackend{inventory: slices.Clone(view.Inventory), source: view.Source}, request
}

func TestMissingReceiveParents(t *testing.T) {
	t.Parallel()
	inventory := []zfs.Dataset{{Name: "backup/root", Type: zfs.Filesystem}, {Name: "backup/root/data", Type: zfs.Filesystem}}
	parents, err := missingReceiveParents("backup/root", "backup/root/data/home/pdf", inventory)
	if err != nil || !slices.Equal(parents, []string{"backup/root/data/home"}) {
		t.Fatalf("parents=%v err=%v", parents, err)
	}
	parents, err = missingReceiveParents("backup/root", "backup/root/leaf", inventory)
	if err != nil || len(parents) != 0 {
		t.Fatalf("direct child parents=%v err=%v", parents, err)
	}
	if _, err := missingReceiveParents("backup/root", "other/root/data", inventory); err == nil {
		t.Fatal("accepted mapped destination outside receive root")
	}
}

func TestApplyFailureRetainsBoundRecoveryProof(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	engine, err := NewLocal(backend, localTestStream{backend: backend, fail: true}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Apply(t.Context(), request, nil); err == nil {
		t.Fatal("injected stream failure succeeded")
	}
	if len(backend.writes) < 4 || !strings.Contains(backend.writes[0], targetBindingPrefix) || !strings.Contains(backend.writes[1], lifecycle.ReferencePrefix) || !strings.HasPrefix(backend.writes[2], "hold ") || backend.writes[3] != "stream" {
		t.Fatalf("unsafe preparation order: %v", backend.writes)
	}
	if len(backend.source.Holds) != 1 {
		t.Fatal("failed transfer did not retain source hold")
	}
}

func TestApplyAllowsUnrelatedSnapshotDuringPreparation(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	request.Snapshot = backend.source.Objects[2].Name
	backend.afterSet = func() {
		backend.source.Objects = append(backend.source.Objects, zfs.Object{Name: request.Source + "@unrelated", Type: "snapshot", GUID: 999, CreateTXG: 5})
	}
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestApplyMarksDatasetChangeDuringPreparationRetryable(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	backend.afterSet = func() { backend.source.Objects[0].GUID++ }
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	_, err = engine.Apply(t.Context(), request, nil)
	var temporary interface{ Temporary() bool }
	if !errors.As(err, &temporary) || !temporary.Temporary() {
		t.Fatalf("preparation change was not retryable: %v", err)
	}
	if slices.Contains(backend.writes, "stream") {
		t.Fatal("stream started after source dataset identity changed")
	}
}

// addOwnedSnapshot appends an owned snapshot of the fixture's root at txg.
func addOwnedSnapshot(t *testing.T, state *zfs.State, txg uint64) string {
	t.Helper()
	metadata, err := lifecycle.NewMetadata(fixtureLineage, time.Date(2026, 9, 6, 12, int(txg), 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	name := "tank/data@" + metadata.Name()
	state.Objects = append(state.Objects, zfs.Object{Name: name, Type: "snapshot", GUID: 100 + txg, CreateTXG: txg})
	for key, value := range metadata.Properties() {
		state.Properties = append(state.Properties, zfs.Property{Dataset: name, Name: key, Value: value, Source: zfs.SourceLocal})
	}
	return name
}

// The root's snapshot job locks the root, not the target, so it may land a
// newer snapshot while a transfer prepares. The stream plans again and sends
// it, rather than failing an attempt the daemon would only retry.
func TestApplyPlansAgainWhenSnapshotLandsDuringPreparation(t *testing.T) {
	t.Parallel()
	request, view := testFixture(t)
	addDestinationBase(&view)
	request.Policy.Incremental = "latest"
	backend := &localBackend{inventory: slices.Clone(view.Inventory), source: view.Source, destination: view.Destination, destExists: true}
	var newer string
	backend.afterSet = func() { newer = addOwnedSnapshot(t, &backend.source, 6) }
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified || result.Plan.Snapshot != newer || result.Plan.Base != view.Source.Objects[1].Name {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if streams := slices.DeleteFunc(slices.Clone(backend.writes), func(write string) bool { return write != "stream" }); len(streams) != 1 {
		t.Fatalf("streams=%d writes=%v", len(streams), backend.writes)
	}
}

func TestApplyBoundsPlanningAgainWhileHistoryKeepsMoving(t *testing.T) {
	t.Parallel()
	request, view := testFixture(t)
	addDestinationBase(&view)
	request.Policy.Incremental = "latest"
	backend := &localBackend{inventory: slices.Clone(view.Inventory), source: view.Source, destination: view.Destination, destExists: true}
	txg := uint64(5)
	var land func()
	land = func() {
		txg++
		addOwnedSnapshot(t, &backend.source, txg)
		backend.afterSet = land
	}
	backend.afterSet = land
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	_, err = engine.Apply(t.Context(), request, nil)
	var changed *PreparationChangedError
	if !errors.As(err, &changed) || !changed.History || !changed.Temporary() {
		t.Fatalf("moving history was not left to a retry: %v", err)
	}
	if slices.Contains(backend.writes, "stream") {
		t.Fatal("stream started while its history was still moving")
	}
}

// A send -I carries the intermediates that exist when it runs. The root's
// prune job locks the root, not the target, so it may destroy one after
// preparation; that one was never sent, and is not missing from the replica.
func TestApplyVerifiesIntermediatesPrunedBeforeTheSend(t *testing.T) {
	t.Parallel()
	request, view := testFixture(t)
	addDestinationBase(&view)
	intermediate := view.Source.Objects[2].Name
	endpoint := addOwnedSnapshot(t, &view.Source, 6)
	backend := &localBackend{inventory: slices.Clone(view.Inventory), source: view.Source, destination: view.Destination, destExists: true}
	backend.beforeSend = func() {
		backend.source.Objects = slices.DeleteFunc(backend.source.Objects, func(object zfs.Object) bool { return object.Name == intermediate })
	}
	engine, err := NewLocal(backend, intermediateStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified || result.Plan.Snapshot != endpoint || !result.Plan.Send.Intermediates {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if slices.ContainsFunc(result.Plan.Expected, func(expected Expected) bool { return expected.Source == intermediate }) {
		t.Fatalf("pruned intermediate still expected: %+v", result.Plan.Expected)
	}
}

// An intermediate the source still has must arrive.
func TestApplyRefusesIntermediateMissingFromTheReplica(t *testing.T) {
	t.Parallel()
	request, view := testFixture(t)
	addDestinationBase(&view)
	intermediate := view.Source.Objects[2].Name
	addOwnedSnapshot(t, &view.Source, 6)
	backend := &localBackend{inventory: slices.Clone(view.Inventory), source: view.Source, destination: view.Destination, destExists: true}
	stream := droppingStream{intermediateStream{backend: backend}, "backup/data" + strings.TrimPrefix(intermediate, "tank/data")}
	engine, err := NewLocal(backend, stream, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := engine.Apply(t.Context(), request, nil); err == nil || result.Verified {
		t.Fatalf("replica missing an intermediate verified: result=%+v err=%v", result, err)
	}
}

// droppingStream loses one received snapshot.
type droppingStream struct {
	intermediateStream
	lost string
}

func (s droppingStream) Run(ctx context.Context, send zfs.SendOptions, receive zfs.ReceiveOptions, estimate zfs.Estimate, report func(zfs.Progress)) (zfs.Progress, error) {
	progress, err := s.intermediateStream.Run(ctx, send, receive, estimate, report)
	s.backend.destination.Objects = slices.DeleteFunc(s.backend.destination.Objects, func(object zfs.Object) bool { return object.Name == s.lost })
	return progress, err
}

func TestApplyChecksBothEndpointsBeforeMutation(t *testing.T) {
	t.Parallel()
	source, request := newLocalBackend(t)
	destination := &localBackend{poolGUID: 12, inventory: []zfs.Dataset{{Name: "backup", Type: zfs.Filesystem, EncryptionRoot: "-"}}, checkErr: errors.New("missing receive permission")}
	request.Transport = "ssh"
	request.RemoteName = "home"
	request.CanonicalTarget = "ssh://replicator@backup.example.net:22/backup/data"
	request.Policy.Remote = []string{"home"}
	request.Policy.SetProperties["readonly"] = "on"
	engine, err := NewRemote(source, destination, remoteTestStream{source: source, destination: destination}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	_, err = engine.Apply(t.Context(), request, nil)
	if err == nil || !strings.Contains(err.Error(), "destination permission preflight: missing receive permission") {
		t.Fatalf("error = %v", err)
	}
	if len(source.writes) != 0 || len(destination.writes) != 0 {
		t.Fatalf("preflight failure followed by mutation: source=%v destination=%v", source.writes, destination.writes)
	}
	if !slices.Equal(source.checks[request.Source], sendPermissions) {
		t.Fatalf("source permissions = %v", source.checks[request.Source])
	}
	wantDestination := []string{"canmount", "create", "destroy", "mount", "readonly", "receive:append", "userprop"}
	if !slices.Equal(destination.checks["backup"], wantDestination) {
		t.Fatalf("destination permissions = %v, want %v", destination.checks["backup"], wantDestination)
	}
}

func TestInspectLocalTargetReportsUnboundAndMismatch(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	inspection, err := InspectLocalTarget(t.Context(), backend, request, backend.source)
	if err != nil || inspection.Status != "unbound" || inspection.Resolved == nil || inspection.Resolved.Anchor != "backup" {
		t.Fatalf("inspection=%+v err=%v", inspection, err)
	}
	encoded, err := encodeBinding(*inspection.Resolved)
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.SetProperties(t.Context(), request.Source, map[string]string{targetBindingProperty(inspection.CanonicalEndpoint): encoded}); err != nil {
		t.Fatal(err)
	}
	inspection, err = InspectLocalTarget(t.Context(), backend, request, backend.source)
	if err != nil || inspection.Status != "verified" {
		t.Fatalf("verified inspection=%+v err=%v", inspection, err)
	}
	backend.source.Properties[len(backend.source.Properties)-1].Value = `{"version":1}`
	inspection, err = InspectLocalTarget(t.Context(), backend, request, backend.source)
	if err == nil || inspection.Status != "invalid-binding" {
		t.Fatalf("invalid inspection=%+v err=%v", inspection, err)
	}
}

func TestInspectTargetRetainsVerifiedBootstrapAnchor(t *testing.T) {
	t.Parallel()
	request := Request{Source: "tank/projects/data", DestinationRoot: "backup", Policy: policy.Effective{Discard: policy.DiscardFirst}}
	mapped := "backup/projects/data"
	anchor := zfs.DatasetIdentity{Name: "backup", Type: zfs.Filesystem, GUID: 10, Pool: "backup", PoolGUID: 11}
	binding, err := bindingFor(request, mapped, anchor)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := encodeBinding(binding)
	if err != nil {
		t.Fatal(err)
	}
	source := boundState(request.Source, binding.CanonicalTarget, encoded)
	backend := &localBackend{
		inventory: []zfs.Dataset{{Name: "backup", Type: zfs.Filesystem}, {Name: "backup/projects", Type: zfs.Filesystem}},
		identities: map[string]zfs.DatasetIdentity{
			"backup":          anchor,
			"backup/projects": {Name: "backup/projects", Type: zfs.Filesystem, GUID: 12, Pool: "backup", PoolGUID: 11},
		},
	}
	inspection, err := InspectTarget(t.Context(), backend, request, source)
	if err != nil || inspection.Status != "verified" || inspection.Resolved == nil || inspection.Resolved.Anchor != "backup" {
		t.Fatalf("inspection=%+v err=%v", inspection, err)
	}
	backend.inventory = append(backend.inventory, zfs.Dataset{Name: mapped, Type: zfs.Filesystem})
	backend.identities[mapped] = zfs.DatasetIdentity{Name: mapped, Type: zfs.Filesystem, GUID: 13, Pool: "backup", PoolGUID: 11}
	if inspection, err = InspectTarget(t.Context(), backend, request, source); err == nil || inspection.Status != "mismatch" {
		t.Fatalf("unexpected exact destination accepted: inspection=%+v err=%v", inspection, err)
	}
}

// A binding pins the mapped dataset it was made for. Configuration names the
// mapped dataset too, but a changed discard moves it, and the replica stays
// where the binding says.
func TestChangedMappingIsRefused(t *testing.T) {
	t.Parallel()
	t.Run("replica", func(t *testing.T) {
		backend, request := newLocalBackend(t)
		engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
		if err != nil {
			t.Fatal(err)
		}
		result, err := engine.Apply(t.Context(), request, nil)
		if err != nil || !result.Verified {
			t.Fatalf("result=%+v err=%v", result, err)
		}
		request.Policy.Discard = policy.DiscardAll
		var changed *MappingChangedError
		if _, err := engine.Preview(t.Context(), request); !errors.As(err, &changed) || changed.Stored != result.Plan.Destination {
			t.Fatalf("changed mapping planned: %v", err)
		}
		inspection, err := InspectTarget(t.Context(), backend, request, backend.source)
		if !errors.As(err, &changed) || inspection.Status != "mismatch" {
			t.Fatalf("inspection=%+v err=%v", inspection, err)
		}
		if _, err := VerifyTargetBinding(t.Context(), backend, backend.source, request); !errors.As(err, &changed) {
			t.Fatalf("changed mapping verified: %v", err)
		}
	})
	t.Run("bootstrap", func(t *testing.T) {
		// Until the replica exists the binding is anchored on an ancestor, and
		// the new mapped dataset is beneath that ancestor too.
		request := Request{Source: "tank/projects/data", DestinationRoot: "backup", Policy: policy.Effective{Discard: policy.DiscardFirst}}
		anchor := zfs.DatasetIdentity{Name: "backup", Type: zfs.Filesystem, GUID: 10, Pool: "backup", PoolGUID: 11}
		binding, err := bindingFor(request, "backup/projects/data", anchor)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := encodeBinding(binding)
		if err != nil {
			t.Fatal(err)
		}
		source := boundState(request.Source, binding.CanonicalTarget, encoded)
		backend := &localBackend{
			inventory:  []zfs.Dataset{{Name: "backup", Type: zfs.Filesystem}},
			identities: map[string]zfs.DatasetIdentity{"backup": anchor},
		}
		request.Policy.Discard = policy.DiscardAll
		inspection, err := InspectTarget(t.Context(), backend, request, source)
		var changed *MappingChangedError
		if !errors.As(err, &changed) || inspection.Status != "mismatch" || changed.Stored != "backup/projects/data" || changed.Configured != "backup/data" {
			t.Fatalf("bootstrap followed the changed mapping: inspection=%+v err=%v", inspection, err)
		}
	})
}

func TestApplyPromotesBindingAfterGUIDVerification(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	request.Policy.Incremental = "latest"
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified {
		t.Fatalf("result=%+v err=%v writes=%v", result, err, backend.writes)
	}
	if result.Plan.TargetBinding.Anchor != result.Plan.Destination || result.Plan.TargetBinding.AnchorGUID != 20 || result.Plan.BindingNew {
		t.Fatalf("binding was not promoted: %+v", result.Plan.TargetBinding)
	}
	if len(backend.source.Holds[result.Plan.Snapshot]) != 0 {
		t.Fatal("verified transfer retained endpoint hold")
	}
}

func TestApplyRotatesProtectedIncrementalAllBase(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	first, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !first.Verified || first.Plan.Mode != "full" {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	if len(backend.source.Holds[first.Plan.Snapshot]) != 1 {
		t.Fatalf("verified incremental-all base was not retained: %v", backend.source.Holds)
	}

	metadata, err := lifecycle.NewMetadata(fixtureLineage, time.Date(2026, 9, 6, 12, 10, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	next := request.Source + "@" + metadata.Name()
	backend.source.Objects = append(backend.source.Objects, zfs.Object{Name: next, Type: "snapshot", GUID: 110, CreateTXG: 10})
	for key, value := range metadata.Properties() {
		backend.source.Properties = append(backend.source.Properties, zfs.Property{Dataset: next, Name: key, Value: value, Source: zfs.SourceLocal})
	}
	second, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !second.Verified || second.Plan.Mode != "incremental-all" {
		t.Fatalf("second=%+v err=%v", second, err)
	}
	if len(backend.source.Holds[first.Plan.Snapshot]) != 0 || len(backend.source.Holds[next]) != 1 {
		t.Fatalf("incremental-all base hold was not rotated: %v", backend.source.Holds)
	}
	state, err := backend.InspectState(t.Context(), request.Source, true)
	if err != nil {
		t.Fatal(err)
	}
	references, err := lifecycle.References(state, request.Source, fixtureLineage)
	if err != nil || len(references) != 1 || references[0].SnapshotName() != next {
		t.Fatalf("references=%+v err=%v", references, err)
	}
}

// Each Apply reads a scope again only after something may have changed it:
// its own preparation, a stream, or a write the read must verify. These counts
// are what that costs; a change to one should be a deliberate new check.
func TestApplyInspectsOnlyAfterChange(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	apply := func(mode string, inspections int) {
		t.Helper()
		backend.inspections, backend.writes = nil, nil
		result, err := engine.Apply(t.Context(), request, nil)
		if err != nil || !result.Verified || result.Plan.Mode != mode {
			t.Fatalf("%s: result=%+v err=%v", mode, result, err)
		}
		if len(backend.inspections) != inspections {
			t.Fatalf("%s: %d inspections, want %d: %v", mode, len(backend.inspections), inspections, backend.inspections)
		}
	}
	apply("full", 9)
	metadata, err := lifecycle.NewMetadata(fixtureLineage, time.Date(2026, 9, 6, 12, 10, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	next := request.Source + "@" + metadata.Name()
	backend.source.Objects = append(backend.source.Objects, zfs.Object{Name: next, Type: "snapshot", GUID: 110, CreateTXG: 10})
	for key, value := range metadata.Properties() {
		backend.source.Properties = append(backend.source.Properties, zfs.Property{Dataset: next, Name: key, Value: value, Source: zfs.SourceLocal})
	}
	apply("incremental-all", 14)
	apply("up-to-date", 6)
	if len(backend.writes) != 0 {
		t.Fatalf("up-to-date apply wrote %v", backend.writes)
	}
}

func TestApplyRetainsNewerPendingRecoveryReference(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	request.Snapshot = backend.source.Objects[1].Name
	service, err := lifecycle.NewService(backend, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	canonical := "local:" + request.DestinationRoot
	newer, err := service.Protect(t.Context(), request.Source, backend.source.Objects[2].Name, canonical)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	state, err := backend.InspectState(t.Context(), request.Source, true)
	if err != nil {
		t.Fatal(err)
	}
	references, err := lifecycle.References(state, request.Source, fixtureLineage)
	if err != nil || !slices.ContainsFunc(references, func(reference lifecycle.Reference) bool {
		return reference.TargetID == newer.TargetID && reference.SnapshotName() == newer.SnapshotName()
	}) {
		t.Fatalf("newer pending reference was released: refs=%+v err=%v", references, err)
	}
}

// recordReports returns a reporter that describes each report as a phase name
// or "progress", in the order the engine reported them.
func recordReports(reports *[]string) Reporter {
	return func(report Report) {
		switch {
		case report.Phase != "" && report.Progress == nil:
			*reports = append(*reports, string(report.Phase))
		case report.Phase == "" && report.Progress != nil:
			*reports = append(*reports, "progress")
		default:
			*reports = append(*reports, fmt.Sprintf("malformed %+v", report))
		}
	}
}

func TestApplyReportsPhasesAroundStream(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	request.Policy.Incremental = "latest"
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	var reports []string
	result, err := engine.Apply(t.Context(), request, recordReports(&reports))
	if err != nil || !result.Verified {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if want := []string{"sending", "progress", "verifying"}; !slices.Equal(reports, want) {
		t.Fatalf("reports = %v, want %v", reports, want)
	}

	// The target now holds the newest snapshot. Nothing is sent, so neither
	// phase is reported: a job that sends nothing never shows sending.
	reports = nil
	result, err = engine.Apply(t.Context(), request, recordReports(&reports))
	if err != nil || !result.Verified || result.Plan.Mode != "up-to-date" {
		t.Fatalf("up-to-date result=%+v err=%v", result, err)
	}
	if len(reports) != 0 {
		t.Fatalf("up-to-date target reported %v", reports)
	}
}

func TestApplyReportsNoVerifyingAfterFailedStream(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	engine, err := NewLocal(backend, localTestStream{backend: backend, fail: true}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	var reports []string
	if _, err := engine.Apply(t.Context(), request, recordReports(&reports)); err == nil {
		t.Fatal("injected stream failure succeeded")
	}
	if want := []string{"sending", "progress"}; !slices.Equal(reports, want) {
		t.Fatalf("reports = %v, want %v", reports, want)
	}
}

// A replica promoted by adoption keeps its source's bindings and suspension
// markers, shown as received or masked by local values. They describe the
// sending installation's destinations, never this root's.
func TestReceivedTargetStateIsProvenance(t *testing.T) {
	t.Parallel()
	request := Request{Source: "tank/data", DestinationRoot: "backup", Policy: policy.Effective{Discard: policy.DiscardFirst}}
	binding, err := bindingFor(request, "backup/data", zfs.DatasetIdentity{Name: "backup", Type: zfs.Filesystem, GUID: 10, Pool: "backup", PoolGUID: 11})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := encodeBinding(binding)
	if err != nil {
		t.Fatal(err)
	}
	canonical := canonicalLocalTarget(request.DestinationRoot)
	bindingKey, suspendedKey := targetBindingProperty(canonical), targetSuspendedProperty(canonical)
	received := zfs.State{
		Properties: []zfs.Property{
			{Dataset: request.Source, Name: bindingKey, Value: `{"foreign":true}`, Source: zfs.SourceReceived},
			{Dataset: request.Source, Name: suspendedKey, Value: "unverified", Source: zfs.SourceReceived},
		},
		Received: map[string]map[string]string{request.Source: {bindingKey: `{"foreign":true}`, suspendedKey: "unverified"}},
	}
	if stored, err := storedTargetBinding(received, request.Source, binding); err != nil || stored != nil {
		t.Fatalf("received binding was read as this root's: %+v err=%v", stored, err)
	}
	if suspended, err := TargetSuspended(received, request.Source, canonical); err != nil || suspended {
		t.Fatalf("received suspension was read as this root's: %v err=%v", suspended, err)
	}
	masked := zfs.State{
		Properties: []zfs.Property{
			{Dataset: request.Source, Name: bindingKey, Value: encoded, Source: zfs.SourceLocal},
			{Dataset: request.Source, Name: lifecycle.VersionProperty, Value: "2", Source: zfs.SourceLocal},
		},
		Received: received.Received,
	}
	if stored, err := storedTargetBinding(masked, request.Source, binding); err != nil || stored == nil || *stored != binding {
		t.Fatalf("local binding over a hidden received one: %+v err=%v", stored, err)
	}
}

// A binding stores the destination's identity and the mapped dataset it was
// made for: everything else is what configuration says about the target, and
// the comparison against a fresh resolution is what checks it.
func TestTargetBindingStoresIdentityAndMapping(t *testing.T) {
	t.Parallel()
	request := Request{Source: "tank/projects/data", DestinationRoot: "backup", Policy: policy.Effective{Discard: policy.DiscardFirst}}
	target, err := bindingTarget(request)
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		anchor zfs.DatasetIdentity
		stored string
	}{
		"bootstrap": {zfs.DatasetIdentity{Name: "backup", GUID: 10, Pool: "backup", PoolGUID: 11}, `{"pool_guid":11,"mapped":"backup/projects/data","anchor_guid":10,"anchor":"backup"}`},
		"replica":   {zfs.DatasetIdentity{Name: "backup/projects/data", GUID: 12, Pool: "backup", PoolGUID: 11}, `{"pool_guid":11,"mapped":"backup/projects/data","anchor_guid":12}`},
	} {
		binding, err := bindingFor(request, target.MappedDataset, test.anchor)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := encodeBinding(binding)
		if err != nil || encoded != test.stored {
			t.Fatalf("%s: stored %s err=%v, want %s", name, encoded, err, test.stored)
		}
		state := boundState(request.Source, target.CanonicalTarget, encoded)
		stored, err := storedTargetBinding(state, request.Source, target)
		if err != nil || stored == nil || *stored != binding {
			t.Fatalf("%s: read back %+v err=%v, want %+v", name, stored, err, binding)
		}
	}
	for name, value := range map[string]string{
		"versioned record":  `{"version":1,"pool_guid":11,"mapped":"backup/projects/data","anchor_guid":12}`,
		"derivable field":   `{"pool_guid":11,"mapped":"backup/projects/data","anchor_guid":12,"destination_root":"backup"}`,
		"no mapping":        `{"pool_guid":11,"anchor_guid":12}`,
		"invalid mapping":   `{"pool_guid":11,"mapped":"/backup","anchor_guid":12}`,
		"anchor outside":    `{"pool_guid":11,"mapped":"backup/projects/data","anchor_guid":10,"anchor":"other"}`,
		"replica as anchor": `{"pool_guid":11,"mapped":"backup/projects/data","anchor_guid":12,"anchor":"backup/projects/data"}`,
		"trailing data":     `{"pool_guid":11,"mapped":"backup/projects/data","anchor_guid":12} {}`,
	} {
		state := boundState(request.Source, target.CanonicalTarget, value)
		if stored, err := storedTargetBinding(state, request.Source, target); err == nil {
			t.Errorf("%s: accepted %+v", name, stored)
		}
	}
}

// boundState is a root in the current format holding one binding.
func boundState(root, canonical, value string) zfs.State {
	return zfs.State{Properties: []zfs.Property{
		{Dataset: root, Name: targetBindingProperty(canonical), Value: value, Source: zfs.SourceLocal},
		{Dataset: root, Name: lifecycle.VersionProperty, Value: "2", Source: zfs.SourceLocal},
	}}
}

// A binding on a root in an older format is reported as needing migration,
// not as an invalid binding, wherever transfer reads it.
func TestBindingOnAnUnmigratedRootNamesMigrate(t *testing.T) {
	t.Parallel()
	backend, request := newLocalBackend(t)
	backend.source.Properties = slices.DeleteFunc(backend.source.Properties, func(p zfs.Property) bool { return p.Name == lifecycle.VersionProperty })
	backend.source.Properties = append(backend.source.Properties, zfs.Property{Dataset: request.Source, Name: targetBindingProperty(canonicalLocalTarget(request.DestinationRoot)), Value: `{"version":1,"transport":"local"}`, Source: zfs.SourceLocal})
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Preview(t.Context(), request); err == nil || !strings.Contains(err.Error(), "boomerangz migrate") {
		t.Fatalf("preview: %v", err)
	}
	if _, err := InspectTarget(t.Context(), backend, request, backend.source); err == nil || !strings.Contains(err.Error(), "boomerangz migrate") {
		t.Fatalf("inspection: %v", err)
	}
}

// resumeTokenFor returns a resume token for snapshot, or for dataset's newest
// snapshot when given a dataset.
func resumeTokenFor(t *testing.T, state zfs.State, name string) string {
	t.Helper()
	var target zfs.Object
	for _, object := range state.Objects {
		if object.Type != "snapshot" {
			continue
		}
		if object.Name == name || (datasetOf(object.Name) == name && object.CreateTXG > target.CreateTXG) {
			target = object
		}
	}
	if target.GUID == 0 {
		t.Fatalf("no snapshot for resume token %s", name)
	}
	return zfstest.ResumeToken(zfstest.ResumeTokenFields{ToGUID: target.GUID, ToName: target.Name})
}

// interruptedBehindNewer leaves an interrupted receive of the fixture's newest
// snapshot with its token on the destination, and a newer endpoint protected
// for the same target, as when the receiver is unreachable across snapshots.
func interruptedBehindNewer(t *testing.T) (backend *localBackend, request Request, interrupted, newest string) {
	t.Helper()
	request, view := testFixture(t)
	addDestinationBase(&view)
	metadata, err := lifecycle.NewMetadata(fixtureLineage, time.Date(2026, 9, 6, 12, 6, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	newest = "tank/data@" + metadata.Name()
	view.Source.Objects = append(view.Source.Objects, zfs.Object{Name: newest, Type: "snapshot", GUID: 106, CreateTXG: 6})
	for key, value := range metadata.Properties() {
		view.Source.Properties = append(view.Source.Properties, zfs.Property{Dataset: newest, Name: key, Value: value, Source: zfs.SourceLocal})
	}
	interrupted = view.Source.Objects[2].Name
	backend = &localBackend{inventory: slices.Clone(view.Inventory), source: view.Source, destination: view.Destination, destExists: true}
	failed, err := NewLocal(backend, localTestStream{backend: backend, fail: true}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	for _, snapshot := range []string{interrupted, newest} {
		pinned := request
		pinned.Snapshot = snapshot
		if _, err := failed.Apply(t.Context(), pinned, nil); err == nil {
			t.Fatalf("interrupted transfer of %s succeeded", snapshot)
		}
	}
	if len(backend.source.Holds[interrupted]) == 0 || len(backend.source.Holds[newest]) == 0 {
		t.Fatalf("both endpoints were not held: %v", backend.source.Holds)
	}
	backend.destination.ResumeTokens = map[string]string{"backup/data": resumeTokenFor(t, backend.source, interrupted)}
	return backend, request, interrupted, newest
}

// zfs send -t carries only the snapshot the token names, so the resume
// finishes that one, and the plan after it carries the stream on to the newer
// endpoint.
func TestApplyResumesTheTokenSnapshotNotTheNewestProof(t *testing.T) {
	t.Parallel()
	backend, request, interrupted, newest := interruptedBehindNewer(t)
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := engine.Preview(t.Context(), request)
	if err != nil || preview.Mode != "resume" || preview.Snapshot != interrupted || preview.Unproven {
		t.Fatalf("resume preview snapshot=%s mode=%s unproven=%t err=%v, want a proven resume of %s", preview.Snapshot, preview.Mode, preview.Unproven, err, interrupted)
	}
	result, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified || !result.Resumed || result.ResumedSnapshot != interrupted || result.Plan.Snapshot != newest {
		t.Fatalf("result resumed=%v resumed_snapshot=%s snapshot=%s verified=%v err=%v", result.Resumed, result.ResumedSnapshot, result.Plan.Snapshot, result.Verified, err)
	}
}

// A token's snapshot can outlive its recovery proof, as releases by earlier
// versions left it. The snapshot is still this lineage's own, which is all a
// normal plan asks of an incremental base, so it is resumed without a proof
// and the pass after it checkpoints the newer endpoint.
func TestApplyResumesOwnedTokenSnapshotWithoutProof(t *testing.T) {
	t.Parallel()
	backend, request, interrupted, newest := interruptedBehindNewer(t)
	service, err := lifecycle.NewService(backend, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	references, err := lifecycle.References(backend.source, request.Source, fixtureLineage)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	for _, reference := range references {
		if reference.SnapshotName() == interrupted {
			if err := service.ReleaseReference(t.Context(), request.Source, reference); err != nil {
				t.Fatal(err)
			}
			released = true
		}
	}
	if !released || len(backend.source.Holds[interrupted]) != 0 {
		t.Fatalf("interrupted endpoint proof was not released: holds=%v", backend.source.Holds)
	}
	engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := engine.Preview(t.Context(), request)
	if err != nil || preview.Mode != "resume" || preview.Snapshot != interrupted || !preview.Unproven {
		t.Fatalf("resume preview snapshot=%s mode=%s unproven=%t err=%v, want an unproven resume of %s", preview.Snapshot, preview.Mode, preview.Unproven, err, interrupted)
	}
	result, err := engine.Apply(t.Context(), request, nil)
	if err != nil || !result.Verified || !result.Resumed || result.ResumedSnapshot != interrupted || result.Plan.Snapshot != newest {
		t.Fatalf("result resumed=%v resumed_snapshot=%s snapshot=%s verified=%v err=%v", result.Resumed, result.ResumedSnapshot, result.Plan.Snapshot, result.Verified, err)
	}
	// The newer endpoint's pass checkpointed and retired every older proof.
	after, err := lifecycle.References(backend.source, request.Source, fixtureLineage)
	if err != nil {
		t.Fatal(err)
	}
	for _, reference := range after {
		if reference.SnapshotName() != newest {
			t.Errorf("older proof %s survived the verified transfer", reference.SnapshotName())
		}
	}
}

// A token for a snapshot that is not this lineage's own - here a foreign
// snapshot on the source - cannot be resumed: nothing says it belongs on the
// replica. It is refused with the way out, rather than resumed and then
// failing verification.
func TestResumeRefusesTokenForForeignSnapshot(t *testing.T) {
	t.Parallel()
	request, view := testFixture(t)
	addDestinationBase(&view)
	backend := &localBackend{inventory: slices.Clone(view.Inventory), source: view.Source, destination: view.Destination, destExists: true}
	failed, err := NewLocal(backend, localTestStream{backend: backend, fail: true}, fixtureInstallation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := failed.Apply(t.Context(), request, nil); err == nil {
		t.Fatal("interrupted transfer succeeded")
	}
	for name, token := range map[string]string{
		"foreign": zfstest.ResumeToken(zfstest.ResumeTokenFields{ToGUID: 103, ToName: "tank/data@foreign"}),
		"missing": zfstest.ResumeToken(zfstest.ResumeTokenFields{ToGUID: 999, ToName: "tank/data@gone"}),
	} {
		backend.destination.ResumeTokens = map[string]string{"backup/data": token}
		engine, err := NewLocal(backend, localTestStream{backend: backend}, fixtureInstallation)
		if err != nil {
			t.Fatal(err)
		}
		snapshot := map[string]string{"foreign": "tank/data@foreign", "missing": "tank/data@gone"}[name]
		_, err = engine.Apply(t.Context(), request, nil)
		if err == nil || !strings.Contains(err.Error(), snapshot) || !strings.Contains(err.Error(), "abort-receive") {
			t.Errorf("%s: resume err=%v, want one naming %s and abort-receive", name, err, snapshot)
		}
	}
}
