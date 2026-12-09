package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pdf/boomerangz/internal/config"
	"github.com/pdf/boomerangz/internal/control"
	controlrpc "github.com/pdf/boomerangz/internal/control/rpc"
	"github.com/pdf/boomerangz/internal/lifecycle"
	"github.com/pdf/boomerangz/internal/statusui"
	"golang.org/x/term"
)

func controlClient(ctx context.Context, cfg config.Config, credential string) (*control.Client, error) {
	if credential == "" {
		return control.DialLocal(ctx, cfg.Paths.SocketPath)
	}
	if !filepath.IsAbs(credential) {
		credential = filepath.Join(cfg.Paths.CredentialsDir, credential+".json")
	}
	bundle, err := control.LoadPairingBundle(credential)
	if err != nil {
		return nil, err
	}
	return control.DialBundle(ctx, bundle)
}

func terminalWidth(writer io.Writer) (bool, int) {
	interactive, width, _ := terminalSize(writer)
	return interactive, width
}

// terminalSize reports whether writer is a terminal and, if so, its width
// and height; 80 by 0 (no height limit) when the size cannot be read.
func terminalSize(writer io.Writer) (interactive bool, width, height int) {
	file, ok := writer.(*os.File)
	if !ok || !term.IsTerminal(int(file.Fd())) {
		return false, 0, 0
	}
	width, height, err := term.GetSize(int(file.Fd()))
	if err != nil {
		return true, 80, 0
	}
	return true, width, height
}

// watchTailLength is how many recent transitions an interactive watch shows
// under the status table.
const watchTailLength = 10

func runStatus(ctx context.Context, out io.Writer, cfg config.Config, credential string, statuses []string, watch, useJSON bool) error {
	client, err := controlClient(ctx, cfg, credential)
	if err != nil {
		return err
	}
	defer func() { _ = client.Connection.Close() }()
	interactive, width := terminalWidth(out)
	interactive = interactive && !useJSON
	// NO_COLOR set to anything but the empty string turns color off
	// (https://no-color.org).
	color := os.Getenv("NO_COLOR") == ""
	if !watch {
		response, err := client.Status.GetStatus(ctx, &controlrpc.GetStatusRequest{})
		if err != nil {
			return err
		}
		if interactive {
			return statusui.Terminal(out, response.GetStatus(), statusui.Options{Width: width, Statuses: statuses, Color: color})
		}
		return statusui.JSON(out, response.GetStatus(), statuses)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.Status.WatchStatus(ctx, &controlrpc.WatchStatusRequest{})
	if err != nil {
		return err
	}
	if !interactive {
		for {
			response, receiveErr := stream.Recv()
			if receiveErr != nil {
				return watchEnded(ctx, receiveErr)
			}
			if err := statusui.WatchJSON(out, response, statuses); err != nil {
				return err
			}
		}
	}
	tail := statusui.NewTail(watchTailLength)
	var frame bytes.Buffer
	ticker := time.NewTicker(watchRedrawInterval)
	defer ticker.Stop()
	err = watchFrames(ctx, stream.Recv, ticker.C, func(response *controlrpc.WatchStatusResponse, fresh bool, now time.Time) error {
		if fresh {
			tail.Add(response.GetTransitions())
		}
		_, width, height := terminalSize(out)
		frame.Reset()
		opts := statusui.Options{Width: width, Statuses: statuses, Color: color, Now: now}
		if err := statusui.Terminal(&frame, response.GetStatus(), opts); err != nil {
			return err
		}
		if err := tail.Terminal(&frame, now, opts); err != nil {
			return err
		}
		return statusui.Redraw(out, statusui.Fit(frame.Bytes(), height))
	})
	return watchEnded(ctx, err)
}

// watchRedrawInterval is how often an interactive watch redraws its last
// snapshot between updates, so relative times keep counting. The display
// shows seconds below a minute, so a second is as fine as it needs to be.
const watchRedrawInterval = time.Second

// watchFrames draws each update receive delivers as it arrives, with fresh
// set, and redraws the latest one on every tick, so relative times keep
// counting while the daemon has nothing new to say. It returns when receive
// fails or ctx ends; nothing is drawn before the first update.
func watchFrames(ctx context.Context, receive func() (*controlrpc.WatchStatusResponse, error), ticks <-chan time.Time, draw func(response *controlrpc.WatchStatusResponse, fresh bool, now time.Time) error) error {
	type received struct {
		response *controlrpc.WatchStatusResponse
		err      error
	}
	updates := make(chan received)
	go func() {
		for {
			response, err := receive()
			select {
			case updates <- received{response, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	var latest *controlrpc.WatchStatusResponse
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case update := <-updates:
			if update.err != nil {
				return update.err
			}
			latest = update.response
			if err := draw(latest, true, time.Now()); err != nil {
				return err
			}
		case now := <-ticks:
			if latest == nil {
				continue
			}
			if err := draw(latest, false, now); err != nil {
				return err
			}
		}
	}
}

// watchEnded maps how a watch stopped to the command's result: the stream
// closing or the command being interrupted is a clean exit, and a watch that
// fell behind ends with an error rather than continuing with a gap.
func watchEnded(ctx context.Context, err error) error {
	select {
	case <-ctx.Done():
		// Interrupted: the stream's own error only reports the cancellation.
		return nil
	default:
	}
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func runTrigger(ctx context.Context, out io.Writer, cfg config.Config, credential string, datasets []string) error {
	client, err := controlClient(ctx, cfg, credential)
	if err != nil {
		return err
	}
	defer func() { _ = client.Connection.Close() }()
	response, err := client.Control.Trigger(ctx, &controlrpc.TriggerRequest{Datasets: datasets})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Accepted []string `json:"accepted"`
	}{response.GetAccepted()})
}

func runConfigReload(ctx context.Context, out io.Writer, socket string) error {
	client, err := control.DialLocal(ctx, socket)
	if err != nil {
		return fmt.Errorf("connect to daemon control socket: %w", err)
	}
	defer func() { _ = client.Connection.Close() }()
	response, err := client.Control.Reload(ctx, &controlrpc.ReloadRequest{})
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(struct {
		Generation      uint64   `json:"generation"`
		Applied         []string `json:"applied"`
		RestartRequired []string `json:"restart_required"`
	}{Generation: response.GetGeneration(), Applied: response.GetApplied(), RestartRequired: response.GetRestartRequired()})
}

func runDaemonClean(ctx context.Context, out io.Writer, cfg config.Config, names []string, recursive, all, destroy bool, forget []string, apply, jsonOutput bool) (bool, error) {
	_, err := os.Lstat(cfg.Paths.SocketPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	client, err := control.DialLocal(ctx, cfg.Paths.SocketPath)
	if err != nil {
		return true, fmt.Errorf("connect to daemon control socket: %w", err)
	}
	defer func() { _ = client.Connection.Close() }()
	response, err := client.Control.Clean(ctx, &controlrpc.CleanRequest{Datasets: names, Recursive: recursive, All: all, DestroyOwnedSnapshots: destroy, ForgetTargets: forget, Apply: apply})
	if err != nil {
		return true, err
	}
	plans := make([]lifecycle.CleanPlan, 0, len(response.GetPlans()))
	for _, source := range response.GetPlans() {
		item := lifecycle.CleanPlan{Dataset: source.GetDataset(), Options: lifecycle.CleanOptions{Recursive: source.GetRecursive(), DestroyOwnedSnapshots: source.GetDestroyOwnedSnapshots(), ForgetTargets: source.GetForgetTargets()}, Blockers: source.GetBlockers(), Warnings: source.GetWarnings(), Applied: int(source.GetApplied())}
		for _, sourceAction := range source.GetActions() {
			item.Actions = append(item.Actions, lifecycle.CleanAction{Operation: sourceAction.GetOperation(), Object: sourceAction.GetObject(), Property: sourceAction.GetProperty(), GUID: sourceAction.GetGuid()})
		}
		plans = append(plans, item)
	}
	var encodeErr error
	if jsonOutput {
		encodeErr = writeJSON(out, plans)
	} else {
		encodeErr = writeCleanPlans(out, plans, apply)
	}
	if response.GetError() != "" {
		return true, errors.Join(errors.New(response.GetError()), encodeErr)
	}
	return true, encodeErr
}

func selectPairingListener(cfg config.Config, name string) (string, config.ListenerConfig, error) {
	if name != "" {
		listener, exists := cfg.Listeners[name]
		if !exists {
			return "", config.ListenerConfig{}, fmt.Errorf("listener %s was not found", name)
		}
		if listener.Network != "tcp" {
			return "", config.ListenerConfig{}, fmt.Errorf("listener %s is not a TCP listener", name)
		}
		return name, listener, nil
	}
	for candidate, listener := range cfg.Listeners {
		if listener.Network == "tcp" {
			if name != "" {
				return "", config.ListenerConfig{}, fmt.Errorf("multiple token listeners exist; select one with --listener")
			}
			name = candidate
		}
	}
	if name == "" {
		return "", config.ListenerConfig{}, fmt.Errorf("no TCP listener is configured")
	}
	return name, cfg.Listeners[name], nil
}

func runPairingCreate(out io.Writer, cfg config.Config, listenerName, clientCert, clientKey string, scopes []string, expiry time.Duration) error {
	name, listener, err := selectPairingListener(cfg, listenerName)
	if err != nil {
		return err
	}
	var expires *time.Time
	if expiry < 0 {
		return fmt.Errorf("token expiry cannot be negative")
	}
	if expiry > 0 {
		value := time.Now().UTC().Add(expiry)
		expires = &value
	}
	store, err := control.NewTokenStore(cfg.Paths.IdentityDir)
	if err != nil {
		return err
	}
	bundle, err := control.CreateListenerPairing(store, cfg.Paths.IdentityDir, name, listener, clientCert, clientKey, scopes, expires)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(bundle)
}

func runPairingImport(out io.Writer, cfg config.Config, name, path string, replace bool) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	stored, err := control.ImportPairingBundle(cfg.Paths.CredentialsDir, name, data, replace)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, stored)
	return err
}

func runPairingList(out io.Writer, cfg config.Config) error {
	pairings, err := control.ListPairings(cfg.Paths.IdentityDir)
	if err != nil {
		return err
	}
	type view struct {
		Role     string     `json:"role"`
		Name     string     `json:"name,omitempty"`
		ID       string     `json:"id"`
		Listener string     `json:"listener,omitempty"`
		Endpoint string     `json:"endpoint,omitempty"`
		AuthMode string     `json:"auth_mode"`
		Scopes   []string   `json:"scopes,omitempty"`
		Created  time.Time  `json:"created,omitempty"`
		Expires  *time.Time `json:"expires,omitempty"`
		Revoked  bool       `json:"revoked,omitempty"`
	}
	result := make([]view, 0, len(pairings))
	for _, pairing := range pairings {
		result = append(result, view{Role: "issued", ID: pairing.ID, Listener: pairing.Listener, AuthMode: pairing.AuthMode, Scopes: pairing.Scopes, Created: pairing.Created, Expires: pairing.Expires, Revoked: pairing.Revoked})
	}
	entries, readErr := os.ReadDir(cfg.Paths.CredentialsDir)
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return readErr
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		bundle, err := control.LoadPairingBundle(filepath.Join(cfg.Paths.CredentialsDir, entry.Name()))
		if err != nil {
			return fmt.Errorf("imported pairing %s: %w", entry.Name(), err)
		}
		authMode := "token"
		if bundle.ClientCert != "" && bundle.TokenID != "" {
			authMode = "mtls+token"
		} else if bundle.ClientCert != "" {
			authMode = "mtls"
		}
		result = append(result, view{Role: "imported", Name: strings.TrimSuffix(entry.Name(), ".json"), ID: bundle.PairingID, Endpoint: bundle.Endpoint, AuthMode: authMode, Scopes: bundle.Scopes, Created: bundle.Created, Expires: bundle.Expires})
	}
	return json.NewEncoder(out).Encode(result)
}

func runPairingRevoke(out io.Writer, cfg config.Config, id string) error {
	store, err := control.NewTokenStore(cfg.Paths.IdentityDir)
	if err != nil {
		return err
	}
	if err := control.RevokePairing(cfg.Paths.IdentityDir, store, id); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "revoked pairing %s\n", id)
	return err
}
