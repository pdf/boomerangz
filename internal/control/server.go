package control

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/pdf/boomerangz/internal/config"
	controlrpc "github.com/pdf/boomerangz/internal/control/rpc"
	"github.com/pdf/boomerangz/internal/daemonstate"
	remoterpc "github.com/pdf/boomerangz/internal/replication/rpc"
	"github.com/pdf/boomerangz/internal/zfs"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// errListenerRetired ends a watch whose listener a reload retired.
const errListenerRetired = "control listener retired by configuration reload"

// Server owns all configured local-control listeners.
type Server struct {
	servers     []*grpc.Server
	listeners   []net.Listener
	sockets     []socketFile
	mu          sync.Mutex
	config      config.Config
	backend     runtime
	replication zfs.Executor
	zfsPath     string
	store       *TokenStore
	endpoints   map[string]*serverEndpoint
	wait        sync.WaitGroup
	logger      *slog.Logger
	reloader    *reloadHandler
	closeOnce   sync.Once
	closeErr    error
	closed      bool
	draining    map[*serverEndpoint]struct{}
	drains      sync.WaitGroup
}

type serverEndpoint struct {
	name       string
	definition config.ListenerConfig
	server     *grpc.Server
	listener   net.Listener
	socket     *socketFile
	// clientCA is the client CA an mTLS endpoint was built to trust; its
	// verification pool is fixed once built, so a change needs a new endpoint.
	clientCA []byte
	retired  atomic.Bool
	// startDrain cancels the context the endpoint's service watches for a
	// drain.
	startDrain context.CancelFunc
}

type socketFile struct {
	path   string
	device uint64
	inode  uint64
}

// Addresses returns the bound addresses for diagnostics and guarded tests.
func (s *Server) Addresses(network string) []string {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var result []string
	for _, listener := range s.listeners {
		if network == "" || listener.Addr().Network() == network {
			result = append(result, listener.Addr().String())
		}
	}
	return result
}

func identifySocket(path string) (socketFile, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return socketFile{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || info.Mode()&os.ModeSocket == 0 {
		return socketFile{}, fmt.Errorf("control socket identity unavailable")
	}
	return socketFile{path: path, device: uint64(stat.Dev), inode: stat.Ino}, nil
}

type peerListener struct{ net.Listener }

func (l peerListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	syscallConn, ok := conn.(syscall.Conn)
	if !ok {
		_ = conn.Close()
		return nil, fmt.Errorf("unix peer credentials unavailable")
	}
	var credentialErr error
	raw, err := syscallConn.SyscallConn()
	if err == nil {
		err = raw.Control(func(fd uintptr) { _, credentialErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) })
	}
	if err != nil || credentialErr != nil {
		_ = conn.Close()
		return nil, errors.Join(err, credentialErr)
	}
	return conn, nil
}

func listenUnix(path string) (net.Listener, error) {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("refusing to replace non-socket %s", path)
		}
		probe, dialErr := (&net.Dialer{Timeout: 100 * time.Millisecond}).DialContext(context.Background(), "unix", path)
		if dialErr == nil {
			_ = probe.Close()
			return nil, fmt.Errorf("control socket is already active: %s", path)
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) && !errors.Is(dialErr, os.ErrNotExist) {
			return nil, fmt.Errorf("cannot verify existing control socket %s: %w", path, dialErr)
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o660); err != nil {
		_ = listener.Close()
		return nil, err
	}
	return peerListener{listener}, nil
}

type certificateReloader struct {
	mu          sync.Mutex
	certFile    string
	keyFile     string
	certificate *tls.Certificate
	logger      *slog.Logger
	listener    string
	lastFailure string
}

func (r *certificateReloader) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	loaded, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err == nil {
		r.certificate = &loaded
		r.lastFailure = ""
	} else if r.certificate != nil && err.Error() != r.lastFailure {
		r.logger.Error("retain previous control TLS identity after reload failure", "listener", r.listener, "error", err)
		r.lastFailure = err.Error()
	}
	if r.certificate == nil {
		return nil, err
	}
	return r.certificate, nil
}

func clientAuthenticated(listener config.ListenerConfig) bool {
	return listener.Network == "tcp" && (listener.AuthMode == "mtls" || listener.AuthMode == "mtls+token")
}

// readClientCA returns the client CA an mTLS listener trusts, the managed CA
// when client_ca is unset, and nil for any other listener.
func readClientCA(listener config.ListenerConfig, identityDir string) ([]byte, error) {
	if !clientAuthenticated(listener) {
		return nil, nil
	}
	path := listener.ClientCA
	if path == "" {
		managedCA, err := ensureManagedClientCA(identityDir)
		if err != nil {
			return nil, err
		}
		path = managedCA
	}
	return os.ReadFile(path)
}

// tlsServerConfig also returns the client CA the configuration trusts.
func tlsServerConfig(name string, listener config.ListenerConfig, identityDir string, logger *slog.Logger) (*tls.Config, []byte, error) {
	if listener.TLSCert == "" {
		managed, err := ensureManagedServerIdentity(identityDir, name, listener.AdvertisedAddress)
		if err != nil {
			return nil, nil, err
		}
		listener.TLSCert, listener.TLSKey = managed.cert, managed.key
	}
	reloader := &certificateReloader{certFile: listener.TLSCert, keyFile: listener.TLSKey, logger: logger, listener: name}
	if _, err := reloader.get(nil); err != nil {
		return nil, nil, err
	}
	result := &tls.Config{MinVersion: tls.VersionTLS13, GetCertificate: reloader.get}
	clientCA, err := readClientCA(listener, identityDir)
	if err != nil {
		return nil, nil, err
	}
	if clientCA != nil {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(clientCA) {
			return nil, nil, fmt.Errorf("client_ca contains no certificates")
		}
		result.ClientAuth = tls.RequireAndVerifyClientCert
		result.ClientCAs = pool
		if listener.ClientCA == "" {
			result.VerifyConnection = func(state tls.ConnectionState) error {
				if len(state.PeerCertificates) == 0 {
					return fmt.Errorf("client supplied no certificate")
				}
				return authorizeManagedClient(identityDir, state.PeerCertificates[0])
			}
		}
	}
	return result, clientCA, nil
}

func methodScope(method string) string {
	if strings.Contains(method, ".replication.v1.RemoteService/") {
		return "replicate"
	}
	if strings.HasSuffix(method, "/GetStatus") || strings.HasSuffix(method, "/WatchStatus") || strings.HasSuffix(method, "/ListDatasets") {
		return "status"
	}
	if strings.HasSuffix(method, "/Trigger") || strings.HasSuffix(method, "/Reconcile") {
		return "trigger"
	}
	return "admin"
}

func authorize(ctx context.Context, store *TokenStore, method string) error {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) != 1 || !strings.HasPrefix(values[0], "Bearer ") {
		return status.Error(codes.Unauthenticated, "token required")
	}
	id, secret, ok := strings.Cut(strings.TrimPrefix(values[0], "Bearer "), ".")
	if !ok || !store.Authorize(id, secret, methodScope(method)) {
		return status.Error(codes.PermissionDenied, "token is invalid or lacks scope")
	}
	return nil
}

func grpcServer(service *service, remote remoterpc.RemoteServiceServer, tokenAuth bool, store *TokenStore, tlsConfig *tls.Config) *grpc.Server {
	var options []grpc.ServerOption
	// Only TCP listeners carry TLS, and only they need transport keepalive.
	if tlsConfig != nil {
		options = append(options, grpc.Creds(credentials.NewTLS(tlsConfig)))
		options = append(options, serverKeepaliveOptions()...)
	}
	if tokenAuth {
		options = append(options,
			grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				if err := authorize(ctx, store, info.FullMethod); err != nil {
					return nil, err
				}
				return handler(ctx, req)
			}),
			grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				if err := authorize(stream.Context(), store, info.FullMethod); err != nil {
					return err
				}
				return handler(srv, stream)
			}),
		)
	}
	server := grpc.NewServer(options...)
	controlrpc.RegisterStatusServiceServer(server, service)
	controlrpc.RegisterControlServiceServer(server, service)
	if remote != nil {
		remoterpc.RegisterRemoteServiceServer(server, remote)
	}
	return server
}

// StartServer binds the default Unix socket plus configured named listeners.
func StartServer(cfg config.Config, backend runtime, logger *slog.Logger) (*Server, error) {
	return startServer(cfg, backend, nil, "", logger)
}

// StartServerWithReplication additionally exposes scoped replication services
// on TCP listeners that configure replication roots.
func StartServerWithReplication(cfg config.Config, backend runtime, replication zfs.Executor, zfsPath string, logger *slog.Logger) (*Server, error) {
	return startServer(cfg, backend, replication, zfsPath, logger)
}

func startServer(cfg config.Config, backend runtime, replication zfs.Executor, zfsPath string, logger *slog.Logger) (*Server, error) {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	store, err := NewTokenStore(cfg.Paths.IdentityDir)
	if err != nil {
		return nil, err
	}
	result := &Server{logger: logger, reloader: &reloadHandler{}, config: cfg.Clone(), backend: backend, replication: replication, zfsPath: zfsPath, store: store, endpoints: make(map[string]*serverEndpoint), draining: make(map[*serverEndpoint]struct{})}
	definitions := listenerDefinitions(cfg)
	names := make([]string, 0, len(definitions))
	for name := range definitions {
		names = append(names, name)
	}
	slices.Sort(names)
	seen := make(map[string]bool)
	for _, name := range names {
		definition := definitions[name]
		key := definition.Network + "\x00" + definition.Address
		if seen[key] {
			continue
		}
		seen[key] = true
		var endpoint *serverEndpoint
		endpoint, err = result.buildEndpoint(name, definition, cfg.Paths.IdentityDir)
		if err != nil {
			_ = result.Close()
			return nil, fmt.Errorf("listener %s: %w", name, err)
		}
		result.startEndpoint(endpoint)
		result.endpoints[name] = endpoint
	}
	result.refreshViewsLocked()
	return result, nil
}

func listenerDefinitions(cfg config.Config) map[string]config.ListenerConfig {
	definitions := map[string]config.ListenerConfig{"@default": {Network: "unix", Address: cfg.Paths.SocketPath}}
	for name, listener := range cfg.Listeners {
		definitions[name] = listener
	}
	return definitions
}

func (s *Server) buildEndpoint(name string, definition config.ListenerConfig, identityDir string) (*serverEndpoint, error) {
	var listener net.Listener
	var tlsConfig *tls.Config
	var err error
	endpoint := &serverEndpoint{name: name, definition: definition}
	switch definition.Network {
	case "unix":
		listener, err = listenUnix(definition.Address)
		if err == nil {
			socket, identifyErr := identifySocket(definition.Address)
			if identifyErr != nil {
				_ = listener.Close()
				return nil, identifyErr
			}
			endpoint.socket = &socket
		}
	case "tcp":
		tlsConfig, endpoint.clientCA, err = tlsServerConfig(name, definition, identityDir, s.logger)
		if err == nil {
			listener, err = (&net.ListenConfig{}).Listen(context.Background(), "tcp", definition.Address)
		}
	default:
		err = fmt.Errorf("unsupported listener network %s", definition.Network)
	}
	if err != nil {
		return nil, err
	}
	endpoint.listener = listener
	var remote remoterpc.RemoteServiceServer
	if len(definition.ReplicationRoots) != 0 {
		if s.replication == nil {
			_ = closeEndpoint(endpoint)
			return nil, fmt.Errorf("replication backend is required")
		}
		served, serverErr := remoterpc.NewServerForRoots(s.replication, definition.ReplicationRoots, s.zfsPath)
		if serverErr != nil {
			_ = closeEndpoint(endpoint)
			return nil, serverErr
		}
		if tracker := receiveTracker(s.backend); tracker != nil {
			served.TrackReceives(tracker, TransportNative)
		}
		remote = served
	}
	drain, startDrain := context.WithCancel(context.Background())
	endpoint.startDrain = startDrain
	server := grpcServer(&service{runtime: s.backend, reloader: s.reloader, reloadAllowed: name == "@default", reportAllowed: definition.Network == "unix", drain: drain}, remote, definition.Network == "tcp" && strings.Contains(definition.AuthMode, "token"), s.store, tlsConfig)
	endpoint.server = server
	return endpoint, nil
}

func (s *Server) startEndpoint(endpoint *serverEndpoint) {
	s.wait.Add(1)
	go func() {
		defer s.wait.Done()
		serveErr := endpoint.server.Serve(endpoint.listener)
		if endpoint.retired.Load() && errors.Is(serveErr, net.ErrClosed) {
			return
		}
		if serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			s.logger.Error("control listener stopped", "name", endpoint.name, "error", serveErr)
		}
	}()
	s.logger.Info("control listener started", "name", endpoint.name, "network", endpoint.definition.Network, "address", endpoint.definition.Address)
}

func (s *Server) refreshViewsLocked() {
	names := make([]string, 0, len(s.endpoints))
	for name := range s.endpoints {
		names = append(names, name)
	}
	slices.Sort(names)
	s.servers = s.servers[:0]
	s.listeners = s.listeners[:0]
	s.sockets = s.sockets[:0]
	for _, name := range names {
		endpoint := s.endpoints[name]
		s.servers = append(s.servers, endpoint.server)
		s.listeners = append(s.listeners, endpoint.listener)
		if endpoint.socket != nil {
			s.sockets = append(s.sockets, *endpoint.socket)
		}
	}
}

func closeEndpoint(endpoint *serverEndpoint) error {
	if endpoint == nil {
		return nil
	}
	if endpoint.startDrain != nil {
		endpoint.startDrain()
	}
	if endpoint.server != nil {
		endpoint.server.Stop()
	}
	var result error
	if endpoint.listener != nil {
		if err := endpoint.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			result = errors.Join(result, err)
		}
	}
	if endpoint.socket != nil {
		current, err := identifySocket(endpoint.socket.path)
		if errors.Is(err, os.ErrNotExist) {
			return result
		}
		if err != nil {
			return errors.Join(result, err)
		}
		if current.device == endpoint.socket.device && current.inode == endpoint.socket.inode {
			if err := os.Remove(endpoint.socket.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				result = errors.Join(result, err)
			}
		}
	}
	return result
}

// drainEndpoint ends endpoint's watches, refuses new calls on its connections,
// waits for every other call in flight to finish however long it takes, and
// then closes it. Only Close stops those calls early.
func (s *Server) drainEndpoint(endpoint *serverEndpoint) error {
	if endpoint == nil || endpoint.server == nil {
		return closeEndpoint(endpoint)
	}
	endpoint.startDrain()
	endpoint.server.GracefulStop()
	return closeEndpoint(endpoint)
}

// retireEndpointLocked stops endpoint accepting before returning, which frees
// its address, and drains its in-flight calls in the background, where Close
// can stop them. The drain cannot run inline: a Reload RPC served by endpoint is
// itself in flight, and a same-address replacement would hold s.mu through it.
func (s *Server) retireEndpointLocked(endpoint *serverEndpoint) {
	endpoint.retired.Store(true)
	closeErr := endpoint.listener.Close()
	if errors.Is(closeErr, net.ErrClosed) {
		closeErr = nil
	}
	s.draining[endpoint] = struct{}{}
	s.drains.Add(1)
	go func() {
		defer s.drains.Done()
		if err := errors.Join(closeErr, s.drainEndpoint(endpoint)); err != nil {
			s.logger.Error("retire reconfigured control listener", "name", endpoint.name, "error", err)
		}
		s.mu.Lock()
		delete(s.draining, endpoint)
		s.mu.Unlock()
	}()
}

func endpointAddress(definition config.ListenerConfig) string {
	return definition.Network + "\x00" + definition.Address
}

// endpointUnchanged reports whether previous can keep serving next as it is.
// The server certificate is loaded for each handshake, but an mTLS endpoint's
// client CA pool is fixed once built, so a changed CA - or one that can no
// longer be read, which the rebuild then reports - needs a new endpoint.
func endpointUnchanged(previous *serverEndpoint, next config.ListenerConfig, identityDir string) bool {
	if !reflect.DeepEqual(previous.definition, next) {
		return false
	}
	clientCA, err := readClientCA(next, identityDir)
	return err == nil && bytes.Equal(previous.clientCA, clientCA)
}

func normalizedDefinitions(cfg config.Config) map[string]config.ListenerConfig {
	definitions := listenerDefinitions(cfg)
	names := make([]string, 0, len(definitions))
	for name := range definitions {
		names = append(names, name)
	}
	slices.Sort(names)
	seen := make(map[string]bool)
	result := make(map[string]config.ListenerConfig)
	for _, name := range names {
		definition := definitions[name]
		key := endpointAddress(definition)
		if seen[key] {
			continue
		}
		seen[key] = true
		result[name] = definition
	}
	return result
}

func (s *Server) validateEndpoint(name string, definition config.ListenerConfig, identityDir string) error {
	if definition.Network == "tcp" {
		if _, _, err := tlsServerConfig(name, definition, identityDir, s.logger); err != nil {
			return err
		}
	}
	if len(definition.ReplicationRoots) != 0 {
		if s.replication == nil {
			return fmt.Errorf("replication backend is required")
		}
		if _, err := remoterpc.NewServerForRoots(s.replication, definition.ReplicationRoots, s.zfsPath); err != nil {
			return err
		}
	}
	return nil
}

// Reload validates and replaces listener definitions. Endpoints are matched to
// the next definitions by address, not by name, because the address is what a
// listener holds: a listener renamed on its address, or two listeners swapping
// addresses, must free the address before it can be bound again. New addresses
// are bound before the active set changes. An address an active endpoint holds
// is fully validated first, then rebound with rollback to the previous endpoint
// on failure.
func (s *Server) Reload(cfg config.Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return net.ErrClosed
	}
	if cfg.Paths.IdentityDir != s.config.Paths.IdentityDir {
		return fmt.Errorf("identity_dir must remain unchanged during listener reload")
	}
	nextDefinitions := normalizedDefinitions(cfg)
	holders := make(map[string]*serverEndpoint, len(s.endpoints))
	for _, endpoint := range s.endpoints {
		holders[endpointAddress(endpoint.definition)] = endpoint
	}
	names := make([]string, 0, len(nextDefinitions))
	for name := range nextDefinitions {
		names = append(names, name)
	}
	slices.Sort(names)

	next := make(map[string]*serverEndpoint, len(nextDefinitions))
	staged := make(map[string]*serverEndpoint)
	// rebinds maps a next name to the active endpoint holding its address.
	rebinds := make(map[string]*serverEndpoint)
	var rebindOrder []string
	closeStaged := func() {
		for _, candidate := range staged {
			_ = closeEndpoint(candidate)
		}
	}
	for _, name := range names {
		definition := nextDefinitions[name]
		holder := holders[endpointAddress(definition)]
		if holder != nil && holder.name == name && endpointUnchanged(holder, definition, cfg.Paths.IdentityDir) {
			next[name] = holder
			continue
		}
		if holder != nil {
			if err := s.validateEndpoint(name, definition, cfg.Paths.IdentityDir); err != nil {
				closeStaged()
				return fmt.Errorf("listener %s: %w", name, err)
			}
			rebinds[name] = holder
			rebindOrder = append(rebindOrder, name)
			continue
		}
		endpoint, err := s.buildEndpoint(name, definition, cfg.Paths.IdentityDir)
		if err != nil {
			closeStaged()
			return fmt.Errorf("listener %s: %w", name, err)
		}
		staged[name] = endpoint
	}

	for index, name := range rebindOrder {
		holder := rebinds[name]
		s.retireEndpointLocked(holder)
		endpoint, err := s.buildEndpoint(name, nextDefinitions[name], cfg.Paths.IdentityDir)
		if err == nil {
			next[name] = endpoint
			continue
		}
		var rollbackErr error
		for _, rebound := range rebindOrder[:index+1] {
			if replacement := next[rebound]; replacement != nil {
				_ = closeEndpoint(replacement)
			}
			previous := rebinds[rebound]
			restored, restoreErr := s.buildEndpoint(previous.name, previous.definition, s.config.Paths.IdentityDir)
			if restoreErr != nil {
				delete(s.endpoints, previous.name)
				rollbackErr = errors.Join(rollbackErr, fmt.Errorf("restore listener %s: %w", previous.name, restoreErr))
				continue
			}
			s.startEndpoint(restored)
			s.endpoints[previous.name] = restored
		}
		closeStaged()
		s.refreshViewsLocked()
		return errors.Join(fmt.Errorf("listener %s: %w", name, err), rollbackErr)
	}

	for _, name := range rebindOrder {
		s.startEndpoint(next[name])
	}
	for name, endpoint := range staged {
		s.startEndpoint(endpoint)
		next[name] = endpoint
	}
	retiring := make(map[*serverEndpoint]bool, len(rebinds))
	for _, holder := range rebinds {
		retiring[holder] = true
	}
	var retired []*serverEndpoint
	for name, endpoint := range s.endpoints {
		if next[name] == endpoint || retiring[endpoint] {
			continue
		}
		retired = append(retired, endpoint)
	}
	s.endpoints = next
	s.config = cfg.Clone()
	s.refreshViewsLocked()
	for _, endpoint := range retired {
		s.retireEndpointLocked(endpoint)
	}
	return nil
}

// SetReloadHandler installs the transaction invoked by the Reload RPC.
func (s *Server) SetReloadHandler(handler func(context.Context) (daemonstate.ReloadResult, error)) {
	s.reloader.mu.Lock()
	s.reloader.fn = handler
	s.reloader.mu.Unlock()
}

// Close stops all RPCs, including those still draining from listeners a reload
// retired, and removes only sockets created by this server.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		endpoints := make([]*serverEndpoint, 0, len(s.endpoints))
		for _, endpoint := range s.endpoints {
			endpoints = append(endpoints, endpoint)
		}
		s.endpoints = make(map[string]*serverEndpoint)
		s.refreshViewsLocked()
		draining := make([]*serverEndpoint, 0, len(s.draining))
		for endpoint := range s.draining {
			draining = append(draining, endpoint)
		}
		s.mu.Unlock()
		for _, endpoint := range draining {
			endpoint.server.Stop()
		}
		for _, endpoint := range endpoints {
			s.closeErr = errors.Join(s.closeErr, closeEndpoint(endpoint))
		}
		s.drains.Wait()
		s.wait.Wait()
	})
	return s.closeErr
}
