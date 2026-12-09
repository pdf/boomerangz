package control

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pdf/boomerangz/internal/config"
	controlrpc "github.com/pdf/boomerangz/internal/control/rpc"
	"github.com/pdf/boomerangz/internal/daemonstate"
	"github.com/pdf/boomerangz/internal/lifecycle"
	remoterpc "github.com/pdf/boomerangz/internal/replication/rpc"
	"github.com/pdf/boomerangz/internal/testutil/ownershiptest"
	"github.com/pdf/boomerangz/internal/zfs"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeRuntime struct {
	mu        sync.Mutex
	triggered []string
	updates   chan daemonstate.Update // nil: deliver the current state once, then nothing
	ended     error
}

type fakeSubscription struct {
	updates <-chan daemonstate.Update
	err     error
}

func (s *fakeSubscription) Updates() <-chan daemonstate.Update { return s.updates }
func (s *fakeSubscription) Err() error                         { return s.err }

type remoteTestBackend struct{ zfs.Executor }

func (remoteTestBackend) ListDatasets(context.Context) ([]zfs.Dataset, error) {
	return []zfs.Dataset{{Name: "tank", Type: zfs.Filesystem}, {Name: "tank/backups", Type: zfs.Filesystem}, {Name: "other/private", Type: zfs.Filesystem}}, nil
}
func (remoteTestBackend) InspectDatasetIdentity(_ context.Context, dataset string) (zfs.DatasetIdentity, error) {
	return zfs.DatasetIdentity{Name: dataset, Type: zfs.Filesystem, GUID: 10, Pool: "tank", PoolGUID: 11}, nil
}

func (f *fakeRuntime) ControlStatus() daemonstate.ControlSnapshot {
	return daemonstate.ControlSnapshot{Observed: time.Unix(10, 0), Generation: 7, Datasets: []daemonstate.DatasetStatus{{Name: "tank/data", Active: true}}, Queues: map[string]daemonstate.QueueSnapshot{"management": {Capacity: 8}}}
}

// SubscribeStatus delivers f.updates when set. Otherwise, like the daemon, it
// delivers the current state first, and then nothing.
func (f *fakeRuntime) SubscribeStatus(context.Context) (daemonstate.Subscription, error) {
	if f.updates != nil {
		return &fakeSubscription{updates: f.updates, err: f.ended}, nil
	}
	initial := make(chan daemonstate.Update, 1)
	initial <- daemonstate.Update{State: f.ControlStatus()}
	return &fakeSubscription{updates: initial}, nil
}
func (f *fakeRuntime) Trigger(names []string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.triggered = append([]string(nil), names...)
	return names, nil
}
func (*fakeRuntime) Reconcile() {}
func (*fakeRuntime) Clean(_ context.Context, names []string, recursive, _, destroy bool, forget []string, apply bool) ([]lifecycle.CleanPlan, error) {
	return []lifecycle.CleanPlan{{Dataset: names[0], Options: lifecycle.CleanOptions{Recursive: recursive, DestroyOwnedSnapshots: destroy, ForgetTargets: forget}, Applied: map[bool]int{true: 1}[apply]}}, nil
}

func TestUnixControlAPI(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	runtime := &fakeRuntime{}
	server, err := StartServer(cfg, runtime, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
	}()
	server.SetReloadHandler(func(context.Context) (daemonstate.ReloadResult, error) {
		return daemonstate.ReloadResult{Generation: 2, Applied: []string{"remotes"}, RestartRequired: []string{"paths.identity_dir"}}, nil
	})
	client, err := DialLocal(t.Context(), cfg.Paths.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Connection.Close() }()
	statusResponse, err := client.Status.GetStatus(t.Context(), &controlrpc.GetStatusRequest{})
	if err != nil || statusResponse.GetStatus().GetGeneration() != 7 {
		t.Fatalf("status=%v err=%v", statusResponse, err)
	}
	trigger, err := client.Control.Trigger(t.Context(), &controlrpc.TriggerRequest{Datasets: []string{"tank/data"}})
	if err != nil || !reflect.DeepEqual(trigger.GetAccepted(), []string{"tank/data"}) {
		t.Fatalf("trigger=%v err=%v", trigger, err)
	}
	clean, err := client.Control.Clean(t.Context(), &controlrpc.CleanRequest{Datasets: []string{"tank/data"}, ForgetTargets: []string{"gone"}, Apply: true})
	if err != nil || clean.GetPlans()[0].GetApplied() != 1 || !reflect.DeepEqual(clean.GetPlans()[0].GetForgetTargets(), []string{"gone"}) {
		t.Fatalf("clean=%v err=%v", clean, err)
	}
	reload, err := client.Control.Reload(t.Context(), &controlrpc.ReloadRequest{})
	if err != nil || reload.GetGeneration() != 2 || !reflect.DeepEqual(reload.GetApplied(), []string{"remotes"}) || !reflect.DeepEqual(reload.GetRestartRequired(), []string{"paths.identity_dir"}) {
		t.Fatalf("reload=%v err=%v", reload, err)
	}
	info, err := os.Stat(cfg.Paths.SocketPath)
	if err != nil || info.Mode().Perm() != 0o660 {
		t.Fatalf("socket mode=%v err=%v", info.Mode(), err)
	}
}

func TestJobStatusCarriesEveryIdentityField(t *testing.T) {
	t.Parallel()
	event := daemonstate.Event{Kind: daemonstate.EventTransition, RunID: 12, Job: "retire:tank/a", State: "succeeded", Identity: daemonstate.Identity{
		Snapshot: "tank/a@two", Base: "tank/a@one", Mode: "incremental-all", Destination: "backup/a", Marker: "set",
		Destroyed: []string{"tank/a@old"}, DestroyedCount: 70, ConfigGeneration: 4,
	}}
	got := toJobStatus(event)
	if got.GetRunId() != 12 || got.GetSnapshot() != "tank/a@two" || got.GetBase() != "tank/a@one" || got.GetMode() != "incremental-all" || got.GetDestination() != "backup/a" || got.GetMarker() != "set" ||
		!reflect.DeepEqual(got.GetDestroyed(), []string{"tank/a@old"}) || got.GetDestroyedCount() != 70 || got.GetConfigGeneration() != 4 {
		t.Fatalf("job status = %v", got)
	}
}

func TestJobStatusCarriesRetryTimeAndAttempts(t *testing.T) {
	t.Parallel()
	retry := time.Unix(1700000000, 7).UTC()
	got := toJobStatus(daemonstate.Event{Kind: daemonstate.EventTransition, Job: "remote:tank/a:offsite", State: "waiting-retry", RetryAt: retry, Attempts: 3})
	if got.GetRetryUnixNano() != retry.UnixNano() || got.GetAttempts() != 3 {
		t.Fatalf("job status = %v", got)
	}
	if got := toJobStatus(daemonstate.Event{Kind: daemonstate.EventTransition, Job: "remote:tank/a:offsite", State: "succeeded"}); got.GetRetryUnixNano() != 0 || got.GetAttempts() != 0 {
		t.Fatalf("a transition with no retry carries retry fields: %v", got)
	}
}

func TestDatasetStatusCarriesClassificationAndBlockedTargets(t *testing.T) {
	t.Parallel()
	snapshot := daemonstate.ControlSnapshot{Datasets: []daemonstate.DatasetStatus{
		{Name: "tank/a", Status: "active", Active: true, Blocked: []daemonstate.BlockedTarget{{Target: "offsite", Remote: true, Reason: "overlap"}}},
		{Name: "tank/a/b", Status: "member", CoveredBy: "tank/a"},
	}}
	for _, datasets := range [][]*controlrpc.DatasetStatus{toSnapshot(snapshot).GetDatasets(), func() []*controlrpc.DatasetStatus {
		response, err := (&service{runtime: fixedRuntime{snapshot}}).ListDatasets(t.Context(), &controlrpc.ListDatasetsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return response.GetDatasets()
	}()} {
		if len(datasets) != 2 || datasets[0].GetStatus() != "active" || len(datasets[0].GetBlocked()) != 1 || datasets[0].GetBlocked()[0].GetTarget() != "offsite" || !datasets[0].GetBlocked()[0].GetRemote() || datasets[0].GetBlocked()[0].GetReason() != "overlap" ||
			datasets[1].GetStatus() != "member" || datasets[1].GetCoveredBy() != "tank/a" {
			t.Fatalf("datasets = %v", datasets)
		}
	}
}

func TestStatusSnapshotCarriesDestinationPermissions(t *testing.T) {
	t.Parallel()
	checked := time.Unix(1700000000, 5).UTC()
	got := toSnapshot(daemonstate.ControlSnapshot{Destinations: []daemonstate.DestinationPermissions{
		{Destination: "offsite", Remote: true, Dataset: "tank/backups", Account: "boomerangz", Missing: []string{"rename"}, Error: "", Checked: checked},
		{Destination: "backup/off", Error: "no existing dataset", Checked: checked},
	}}).GetDestinations()
	if len(got) != 2 || got[0].GetDestination() != "offsite" || !got[0].GetRemote() || got[0].GetDataset() != "tank/backups" || got[0].GetAccount() != "boomerangz" ||
		!reflect.DeepEqual(got[0].GetMissing(), []string{"rename"}) || got[0].GetCheckedUnixNano() != checked.UnixNano() || got[1].GetError() != "no existing dataset" || got[1].GetRemote() {
		t.Fatalf("destinations = %v", got)
	}
}

func TestWatchStatusSendsEachUpdateWithItsTransitions(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	updates := make(chan daemonstate.Update)
	server, err := StartServer(cfg, &fakeRuntime{updates: updates, ended: errors.New("status subscriber fell behind")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	client, err := DialLocal(t.Context(), cfg.Paths.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Connection.Close() }()
	stream, err := client.Status.WatchStatus(t.Context(), &controlrpc.WatchStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	updates <- daemonstate.Update{State: daemonstate.ControlSnapshot{Revision: 1}}
	response, err := stream.Recv()
	if err != nil || response.GetStatus().GetRevision() != 1 || len(response.GetTransitions()) != 0 {
		t.Fatalf("initial response=%v err=%v", response, err)
	}
	at := time.Unix(30, 0).UTC()
	transitions := []daemonstate.Event{
		{Kind: daemonstate.EventTransition, Pool: "transfer", Job: "remote:tank/data:offsite", Scope: "tank/data", Target: "offsite", State: "sending", At: at},
		{Kind: daemonstate.EventTransition, Pool: "transfer", Job: "remote:tank/data:offsite", Scope: "tank/data", Target: "offsite", State: "waiting-retry", Reason: "connection reset", At: at.Add(time.Second)},
	}
	updates <- daemonstate.Update{Transitions: transitions, State: daemonstate.ControlSnapshot{Revision: 3, Jobs: transitions[1:]}}
	response, err = stream.Recv()
	if err != nil || response.GetStatus().GetRevision() != 3 {
		t.Fatalf("update response=%v err=%v", response, err)
	}
	var got []string
	for _, transition := range response.GetTransitions() {
		got = append(got, strings.Join([]string{transition.GetPool(), transition.GetJob(), transition.GetDataset(), transition.GetTarget(), transition.GetState(), transition.GetReason(), strconv.FormatInt(transition.GetChangedUnixNano(), 10)}, "|"))
	}
	want := []string{
		"transfer|remote:tank/data:offsite|tank/data|offsite|sending||" + strconv.FormatInt(at.UnixNano(), 10),
		"transfer|remote:tank/data:offsite|tank/data|offsite|waiting-retry|connection reset|" + strconv.FormatInt(at.Add(time.Second).UnixNano(), 10),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("transitions=%q, want %q", got, want)
	}
	// An update that changed state without a transition, such as a view
	// change, is sent as it arrives and carries no transitions.
	updates <- daemonstate.Update{State: daemonstate.ControlSnapshot{Revision: 4, Jobs: transitions[1:]}}
	response, err = stream.Recv()
	if err != nil || response.GetStatus().GetRevision() != 4 || len(response.GetTransitions()) != 0 {
		t.Fatalf("state-only response=%v err=%v", response, err)
	}
	// A subscription that ends while the client is connected ends the watch
	// with an error rather than leaving it silently stale.
	close(updates)
	for {
		if _, err = stream.Recv(); err != nil {
			break
		}
	}
	if status.Code(err) != codes.Aborted {
		t.Fatalf("ended watch err=%v, want Aborted", err)
	}
}

func TestServerReloadMovesDefaultUnixSocket(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "before.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	server, err := StartServer(cfg, &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	next := cfg.Clone()
	next.Paths.SocketPath = filepath.Join(dir, "after.sock")
	if err := server.Reload(next); err != nil {
		t.Fatal(err)
	}
	client, err := DialLocal(t.Context(), next.Paths.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Connection.Close() }()
	if _, err := client.Status.GetStatus(t.Context(), &controlrpc.GetStatusRequest{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(cfg.Paths.SocketPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("previous control socket was not retired: %v", err)
	}
}

func TestServerReloadFailureRetainsActiveListeners(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	server, err := StartServer(cfg, &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	blocked := filepath.Join(dir, "not-a-socket")
	if err := os.WriteFile(blocked, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	next := cfg.Clone()
	next.Listeners["blocked"] = config.ListenerConfig{Network: "unix", Address: blocked}
	if err := server.Reload(next); err == nil {
		t.Fatal("listener collision was accepted")
	}
	client, err := DialLocal(t.Context(), cfg.Paths.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Connection.Close() }()
	if _, err := client.Status.GetStatus(t.Context(), &controlrpc.GetStatusRequest{}); err != nil {
		t.Fatalf("active listener was lost after rollback: %v", err)
	}
}

func TestServerReloadReplacesSameAddressAuthentication(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ca, certificate, key, clientCertificate, clientKey := writeMTLSPKI(t, dir)
	reservation, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reservation.Addr().String()
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	cfg.Listeners["network"] = config.ListenerConfig{Network: "tcp", Address: address, AuthMode: "token", TLSCert: certificate, TLSKey: key}
	server, err := StartServer(cfg, &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	next := cfg.Clone()
	listener := next.Listeners["network"]
	listener.AuthMode = "mtls"
	listener.ClientCA = ca
	next.Listeners["network"] = listener
	if err := server.Reload(next); err != nil {
		t.Fatal(err)
	}
	caPEM, err := os.ReadFile(ca)
	if err != nil {
		t.Fatal(err)
	}
	bundle := PairingBundle{Version: 1, Endpoint: address, TrustMode: "ca", CAPEM: string(caPEM), ServerName: "localhost", ClientCert: string(clientCertificate), ClientKey: string(clientKey)}
	client, err := DialBundle(t.Context(), bundle)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Connection.Close() }()
	if _, err := client.Status.GetStatus(t.Context(), &controlrpc.GetStatusRequest{}); err != nil {
		t.Fatal(err)
	}
}

// reserveTCPAddress returns a loopback address that was free a moment ago, for
// tests that must name the same address across a reload.
func reserveTCPAddress(t *testing.T) string {
	t.Helper()
	reservation, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reservation.Addr().String()
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func TestServerReloadRenamesTCPReceiver(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	certificate, key := writeCertificate(t, dir)
	address := reserveTCPAddress(t)
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	cfg.Listeners["before"] = config.ListenerConfig{Network: "tcp", Address: address, AuthMode: "token", TLSCert: certificate, TLSKey: key, ReplicationRoots: []string{"tank/backups"}}
	server, err := StartServerWithReplication(cfg, &fakeRuntime{}, remoteTestBackend{}, "/bin/true", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	next := cfg.Clone()
	next.Listeners["after"] = next.Listeners["before"]
	delete(next.Listeners, "before")
	if err := server.Reload(next); err != nil {
		t.Fatalf("rename on the same address: %v", err)
	}
	server.mu.Lock()
	_, kept := server.endpoints["before"]
	renamed := server.endpoints["after"]
	server.mu.Unlock()
	if kept {
		t.Fatal("renamed receiver is still registered under its old name")
	}
	if renamed == nil || renamed.definition.Address != address {
		t.Fatalf("renamed receiver endpoint=%+v, want one on %s", renamed, address)
	}
	store, err := NewTokenStore(cfg.Paths.IdentityDir)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := CreatePairingBundle(store, address, certificate, "", "localhost", false, "", "", []string{"replicate"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := DialPairingConnection(bundle)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()
	if _, err := remoterpc.NewRemoteServiceClient(connection).Capabilities(t.Context(), &remoterpc.CapabilitiesRequest{}); err != nil {
		t.Fatalf("renamed receiver does not serve replication: %v", err)
	}
}

func TestServerReloadSwapsListenerAddresses(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	certificate, key := writeCertificate(t, dir)
	first, second := reserveTCPAddress(t), reserveTCPAddress(t)
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	cfg.Listeners["a"] = config.ListenerConfig{Network: "tcp", Address: first, AuthMode: "token", TLSCert: certificate, TLSKey: key}
	cfg.Listeners["b"] = config.ListenerConfig{Network: "tcp", Address: second, AuthMode: "token", TLSCert: certificate, TLSKey: key}
	server, err := StartServer(cfg, &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	next := cfg.Clone()
	next.Listeners["a"], next.Listeners["b"] = cfg.Listeners["b"], cfg.Listeners["a"]
	if err := server.Reload(next); err != nil {
		t.Fatalf("swap listener addresses: %v", err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if got := server.endpoints["a"].definition.Address; got != second {
		t.Errorf("listener a address=%s, want %s", got, second)
	}
	if got := server.endpoints["b"].definition.Address; got != first {
		t.Errorf("listener b address=%s, want %s", got, first)
	}
	if len(server.listeners) != 3 {
		t.Errorf("active listeners=%d, want 3", len(server.listeners))
	}
}

func TestServerNeverReplacesNonSocket(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "control.sock")
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Paths.SocketPath = path
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	if _, err := StartServer(cfg, &fakeRuntime{}, nil); err == nil {
		t.Fatal("non-socket was replaced")
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "keep" {
		t.Fatalf("data=%q err=%v", data, err)
	}
}

func writeCertificate(t *testing.T, dir string) (string, string) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	certificate := filepath.Join(dir, "server.crt")
	key := filepath.Join(dir, "server.key")
	keyDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certificate, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certificate, key
}

func writeMTLSPKI(t *testing.T, dir string) (caPath, serverCertPath, serverKeyPath string, clientCert, clientKey []byte) {
	t.Helper()
	caPublic, caPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(10), Subject: pkix.Name{CommonName: "test CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, caPublic, caPrivate)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	issue := func(serial int64, name string, usage x509.ExtKeyUsage) ([]byte, []byte) {
		public, private, keyErr := ed25519.GenerateKey(rand.Reader)
		if keyErr != nil {
			t.Fatal(keyErr)
		}
		template := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name}, DNSNames: []string{name}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
		der, createErr := x509.CreateCertificate(rand.Reader, template, ca, public, caPrivate)
		if createErr != nil {
			t.Fatal(createErr)
		}
		keyDER, marshalErr := x509.MarshalPKCS8PrivateKey(private)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	}
	serverCert, serverKey := issue(11, "localhost", x509.ExtKeyUsageServerAuth)
	clientCert, clientKey = issue(12, "client", x509.ExtKeyUsageClientAuth)
	caPath = filepath.Join(dir, "ca.crt")
	serverCertPath = filepath.Join(dir, "mtls-server.crt")
	serverKeyPath = filepath.Join(dir, "mtls-server.key")
	for path, data := range map[string][]byte{caPath: caPEM, serverCertPath: serverCert, serverKeyPath: serverKey} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return caPath, serverCertPath, serverKeyPath, clientCert, clientKey
}

func TestTLSScopedTokenAndPairing(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	certificate, key := writeCertificate(t, dir)
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	cfg.Listeners["network"] = config.ListenerConfig{Network: "tcp", Address: "127.0.0.1:0", AuthMode: "token", TLSCert: certificate, TLSKey: key}
	server, err := StartServer(cfg, &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	var endpoint string
	for _, listener := range server.listeners {
		if listener.Addr().Network() == "tcp" {
			endpoint = listener.Addr().String()
		}
	}
	store, err := NewTokenStore(cfg.Paths.IdentityDir)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := CreatePairingBundle(store, endpoint, certificate, "", "localhost", false, "", "", []string{"status"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	client, err := DialBundle(t.Context(), bundle)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Connection.Close() }()
	if _, err := client.Status.GetStatus(t.Context(), &controlrpc.GetStatusRequest{}); err != nil {
		t.Fatal(err)
	}
	_, err = client.Control.Trigger(t.Context(), &controlrpc.TriggerRequest{})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("trigger error=%v", err)
	}
	adminBundle, err := CreatePairingBundle(store, endpoint, certificate, "", "localhost", false, "", "", []string{"admin"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	adminClient, err := DialBundle(t.Context(), adminBundle)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := adminClient.Control.Reload(t.Context(), &controlrpc.ReloadRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("remote reload error=%v", err)
	}
	_ = adminClient.Connection.Close()
	encoded, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	imported, err := ImportPairingBundle(filepath.Join(dir, "credentials"), "server", encoded, false)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadPairingBundle(imported)
	if err != nil || loaded.TokenID != bundle.TokenID {
		t.Fatalf("loaded=%v err=%v", loaded, err)
	}
	if err := store.Revoke(bundle.TokenID); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Status.GetStatus(t.Context(), &controlrpc.GetStatusRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("revoked token error=%v", err)
	}
}

func TestTokenStoreNeverListsVerifier(t *testing.T) {
	t.Parallel()
	store, err := NewTokenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	record, secret, err := store.Create([]string{"trigger", "status"}, nil)
	if err != nil || len(secret) != 64 || record.Hash != "" {
		t.Fatalf("record=%v secret length=%d err=%v", record, len(secret), err)
	}
	if !store.Authorize(record.ID, secret, "status") || store.Authorize(record.ID, secret, "admin") {
		t.Fatal("scope authorization failed")
	}
	stored, err := os.ReadFile(filepath.Join(store.dir, tokenFilename))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(stored, []byte(secret)) {
		t.Fatal("token secret was persisted")
	}
	listed, err := store.List()
	if err != nil || listed[0].Hash != "" {
		t.Fatalf("listed=%v err=%v", listed, err)
	}
}

func TestReplicationScopesAreDistinctFromControlScopes(t *testing.T) {
	t.Parallel()
	for method, want := range map[string]string{
		"/boomerangz.control.v1.StatusService/ListDatasets": "status",
		"/boomerangz.control.v1.ControlService/Trigger":     "trigger",
		"/boomerangz.control.v1.ControlService/Reload":      "admin",
	} {
		if got := methodScope(method); got != want {
			t.Errorf("methodScope(%q)=%q, want %q", method, got, want)
		}
	}
}

// Every replication operation, destination pruning and retirement included,
// is part of keeping a target replicated, so one scope covers the service.
func TestEveryReplicationMethodNeedsReplicateScope(t *testing.T) {
	t.Parallel()
	desc := remoterpc.RemoteService_ServiceDesc
	var methods []string
	for _, method := range desc.Methods {
		methods = append(methods, method.MethodName)
	}
	for _, stream := range desc.Streams {
		methods = append(methods, stream.StreamName)
	}
	if !slices.Contains(methods, "DestroySnapshot") || !slices.Contains(methods, "Receive") {
		t.Fatalf("service descriptor lists %v", methods)
	}
	for _, method := range methods {
		full := "/" + desc.ServiceName + "/" + method
		if got := methodScope(full); got != "replicate" {
			t.Errorf("methodScope(%q)=%q, want replicate", full, got)
		}
	}
}

func TestRetiredPruneScopeIsNoLongerIssued(t *testing.T) {
	t.Parallel()
	if _, err := normalizeScopes([]string{"replicate", "prune"}); err == nil {
		t.Fatal("prune scope accepted for a new token")
	}
}

func TestImportDropsRetiredScopes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	bundle := PairingBundle{Version: 1, Endpoint: "localhost:7443", TrustMode: "system", ServerName: "localhost", TokenID: strings.Repeat("ab", 16), Secret: strings.Repeat("cd", 32)}
	encode := func(t *testing.T, scopes ...string) []byte {
		t.Helper()
		bundle.Scopes = scopes
		encoded, err := json.Marshal(bundle)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	imported, err := ImportPairingBundle(dir, "old", encode(t, "prune", "replicate"), false)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadPairingBundle(imported)
	if err != nil || !slices.Equal(loaded.Scopes, []string{"replicate"}) {
		t.Fatalf("loaded scopes=%v err=%v", loaded.Scopes, err)
	}
	// A token whose only scope was retired never authorized anything.
	if _, err := ImportPairingBundle(dir, "only-prune", encode(t, "prune"), false); err == nil || !strings.Contains(err.Error(), "retired") {
		t.Fatalf("prune-only bundle imported: %v", err)
	}
}

// Pairing commands run through sudo on a packaged host, and the daemon runs
// as the service account. Everything they write must belong to the account
// owning the directory it lands in, or the daemon cannot read its own token
// verifiers, listener identity, or imported bundles and fails to start.
func TestPairingWritesInheritServiceOwnership(t *testing.T) {
	recorder := ownershiptest.Record(t)
	root := t.TempDir()
	identityDir := filepath.Join(root, "identity")
	listener := config.ListenerConfig{Network: "tcp", Address: "0.0.0.0:7443", AdvertisedAddress: "localhost:7443", AuthMode: "mtls+token"}
	store, err := NewTokenStore(identityDir)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := CreateListenerPairing(store, identityDir, "replication", listener, "", "", []string{"replicate"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := RevokePairing(identityDir, store, bundle.PairingID); err != nil {
		t.Fatal(err)
	}
	recorder.Inherited(t, identityDir)

	credentialsDir := filepath.Join(root, "credentials.d")
	encoded, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	imported, err := ImportPairingBundle(credentialsDir, "home-backup", encoded, false)
	if err != nil {
		t.Fatal(err)
	}
	recorder.Inherited(t, credentialsDir)
	// The packaged credentials_dir is root:boomerangz 0750, so the daemon
	// reads an imported bundle through its group.
	for path, want := range map[string]os.FileMode{credentialsDir: 0o750, imported: 0o640} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s mode=%o, want %o", path, got, want)
		}
	}
}

func TestTCPReplicationRequiresReplicateScope(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	certificate, key := writeCertificate(t, dir)
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	cfg.Listeners["replication"] = config.ListenerConfig{Network: "tcp", Address: "127.0.0.1:0", AuthMode: "token", TLSCert: certificate, TLSKey: key, ReplicationRoots: []string{"tank/backups"}}
	server, err := StartServerWithReplication(cfg, &fakeRuntime{}, remoteTestBackend{}, "/bin/true", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	var endpoint string
	for _, listener := range server.listeners {
		if listener.Addr().Network() == "tcp" {
			endpoint = listener.Addr().String()
		}
	}
	store, err := NewTokenStore(cfg.Paths.IdentityDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		scope string
		code  codes.Code
	}{{scope: "status", code: codes.PermissionDenied}, {scope: "replicate", code: codes.OK}} {
		bundle, err := CreatePairingBundle(store, endpoint, certificate, "", "localhost", false, "", "", []string{test.scope}, nil)
		if err != nil {
			t.Fatal(err)
		}
		connection, err := DialPairingConnection(bundle)
		if err != nil {
			t.Fatal(err)
		}
		_, callErr := remoterpc.NewRemoteServiceClient(connection).Capabilities(t.Context(), &remoterpc.CapabilitiesRequest{})
		_ = connection.Close()
		if status.Code(callErr) != test.code {
			t.Fatalf("scope %s replication code=%s err=%v", test.scope, status.Code(callErr), callErr)
		}
	}
}

func TestCertificateReloadRetainsLastCompletePair(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	certificate, key := writeCertificate(t, dir)
	reloader := &certificateReloader{certFile: certificate, keyFile: key, logger: slog.New(slog.DiscardHandler), listener: "test"}
	first, err := reloader.get(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, []byte("incomplete renewal"), 0o600); err != nil {
		t.Fatal(err)
	}
	retained, err := reloader.get(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first.Certificate, retained.Certificate) {
		t.Fatal("failed reload did not retain prior certificate")
	}
}

func TestMTLSAndTokenListenerRequiresBothCredentials(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ca, certificate, key, clientCertificate, clientKey := writeMTLSPKI(t, dir)
	caPEM, err := os.ReadFile(ca)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	cfg.Listeners["mtls"] = config.ListenerConfig{Network: "tcp", Address: "127.0.0.1:0", AuthMode: "mtls+token", TLSCert: certificate, TLSKey: key, ClientCA: ca}
	server, err := StartServer(cfg, &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	var endpoint string
	for _, listener := range server.listeners {
		if listener.Addr().Network() == "tcp" {
			endpoint = listener.Addr().String()
		}
	}
	store, err := NewTokenStore(cfg.Paths.IdentityDir)
	if err != nil {
		t.Fatal(err)
	}
	record, secret, err := store.Create([]string{"status"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	bundle := PairingBundle{Version: 1, Endpoint: endpoint, TrustMode: "ca", CAPEM: string(caPEM), ServerName: "localhost", ClientCert: string(clientCertificate), ClientKey: string(clientKey), TokenID: record.ID, Secret: secret, Scopes: record.Scopes}
	client, err := DialBundle(t.Context(), bundle)
	if err != nil {
		t.Fatal(err)
	}
	_ = client.Connection.Close()
}

func TestManagedServerAndClientPKI(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	cfg.Listeners["managed"] = config.ListenerConfig{Network: "tcp", Address: "127.0.0.1:0", AdvertisedAddress: "localhost:7443", AuthMode: "mtls"}
	server, err := StartServer(cfg, &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		filepath.Join(cfg.Paths.IdentityDir, "pki", "listeners", "managed", "ca.crt"),
		filepath.Join(cfg.Paths.IdentityDir, "pki", "listeners", "managed", "ca.key"),
		filepath.Join(cfg.Paths.IdentityDir, "pki", "listeners", "managed", "server.pem"),
		filepath.Join(cfg.Paths.IdentityDir, "pki", "clients", "ca.crt"),
		filepath.Join(cfg.Paths.IdentityDir, "pki", "clients", "ca.key"),
	} {
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("managed PKI file %s: %v", path, statErr)
		}
		if !info.Mode().IsRegular() {
			t.Fatalf("managed PKI file %s is not regular", path)
		}
		if (filepath.Ext(path) == ".key" || filepath.Ext(path) == ".pem") && info.Mode().Perm()&0o077 != 0 {
			t.Fatalf("managed private key %s mode=%o", path, info.Mode().Perm())
		}
	}
}

func TestManagedMTLSPairingNeedsNoTokenOrClientFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := config.Defaults()
	cfg.Paths.SocketPath = filepath.Join(dir, "control.sock")
	cfg.Paths.IdentityDir = filepath.Join(dir, "identity")
	listenerConfig := config.ListenerConfig{Network: "tcp", Address: "127.0.0.1:0", AdvertisedAddress: "localhost:7443", AuthMode: "mtls"}
	cfg.Listeners["managed"] = listenerConfig
	server, err := StartServer(cfg, &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	for _, listener := range server.listeners {
		if address, ok := listener.Addr().(*net.TCPAddr); ok {
			listenerConfig.AdvertisedAddress = "localhost:" + strconv.Itoa(address.Port)
		}
	}
	store, err := NewTokenStore(cfg.Paths.IdentityDir)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := CreateListenerPairing(store, cfg.Paths.IdentityDir, "managed", listenerConfig, "", "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if bundle.TokenID != "" || bundle.Secret != "" || bundle.ClientCert == "" || bundle.ClientKey == "" || bundle.ClientID == "" {
		t.Fatalf("unexpected managed mTLS pairing: %+v", bundle)
	}
	pairings, err := ListPairings(cfg.Paths.IdentityDir)
	if err != nil || len(pairings) != 1 || pairings[0].ID != bundle.PairingID {
		t.Fatalf("pairings=%v err=%v", pairings, err)
	}
	connection, err := DialPairingConnection(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := controlrpc.NewStatusServiceClient(connection).GetStatus(t.Context(), &controlrpc.GetStatusRequest{}); err != nil {
		t.Fatal(err)
	}
	if err := connection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := RevokePairing(cfg.Paths.IdentityDir, store, bundle.PairingID); err != nil {
		t.Fatal(err)
	}
	connection, err = DialPairingConnection(bundle)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()
	if _, err := controlrpc.NewStatusServiceClient(connection).GetStatus(t.Context(), &controlrpc.GetStatusRequest{}); err == nil {
		t.Fatal("revoked managed mTLS identity was accepted")
	}
}

// fixedRuntime serves one snapshot; anything else it is asked panics.
type fixedRuntime struct{ snapshot daemonstate.ControlSnapshot }

func (r fixedRuntime) ControlStatus() daemonstate.ControlSnapshot { return r.snapshot }
func (fixedRuntime) SubscribeStatus(context.Context) (daemonstate.Subscription, error) {
	panic("not used")
}
func (fixedRuntime) Trigger([]string) ([]string, error) { panic("not used") }
func (fixedRuntime) Reconcile()                         { panic("not used") }
func (fixedRuntime) Clean(context.Context, []string, bool, bool, bool, []string, bool) ([]lifecycle.CleanPlan, error) {
	panic("not used")
}

func TestImportRefusesExistingCredentialWithoutReplace(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first := importTestBundle(t, strings.Repeat("ab", 16))
	imported, err := ImportPairingBundle(dir, "home-backup", first, false)
	if err != nil {
		t.Fatal(err)
	}
	_, err = ImportPairingBundle(dir, "home-backup", importTestBundle(t, strings.Repeat("ef", 16)), false)
	if err == nil || !strings.Contains(err.Error(), "--replace") {
		t.Fatalf("second import err=%v, want one naming --replace", err)
	}
	loaded, err := LoadPairingBundle(imported)
	if err != nil || loaded.TokenID != strings.Repeat("ab", 16) {
		t.Fatalf("existing credential changed: token=%s err=%v", loaded.TokenID, err)
	}
}

func TestImportReplacesExistingCredential(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if _, err := ImportPairingBundle(dir, "home-backup", importTestBundle(t, strings.Repeat("ab", 16)), false); err != nil {
		t.Fatal(err)
	}
	imported, err := ImportPairingBundle(dir, "home-backup", importTestBundle(t, strings.Repeat("ef", 16)), true)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadPairingBundle(imported)
	if err != nil || loaded.TokenID != strings.Repeat("ef", 16) {
		t.Fatalf("replaced credential token=%s err=%v", loaded.TokenID, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "home-backup.json" {
		t.Fatalf("credentials directory holds %v, want only home-backup.json", entries)
	}
}

func TestImportReplaceCreatesMissingCredential(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	imported, err := ImportPairingBundle(dir, "home-backup", importTestBundle(t, strings.Repeat("ab", 16)), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadPairingBundle(imported); err != nil {
		t.Fatal(err)
	}
}

func importTestBundle(t *testing.T, tokenID string) []byte {
	t.Helper()
	bundle := PairingBundle{Version: 1, Endpoint: "localhost:7443", TrustMode: "system", ServerName: "localhost", TokenID: tokenID, Secret: strings.Repeat("cd", 32), Scopes: []string{"replicate"}}
	encoded, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
