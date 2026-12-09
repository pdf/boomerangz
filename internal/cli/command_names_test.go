package cli

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestDatasetCleanCommandName(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"clean", "cleanup"} {
		var output bytes.Buffer
		directory := t.TempDir()
		configPath := filepath.Join(directory, "config.toml")
		configBody := []byte("[paths]\nsocket_path = \"" + filepath.Join(directory, "control.sock") + "\"\n")
		if err := os.WriteFile(configPath, configBody, 0600); err != nil {
			t.Fatal(err)
		}
		args := []string{"dataset", "--config", configPath, "--config-dir", filepath.Join(directory, "config.d"), name, "tank/data"}
		err := runWithReader(t.Context(), args, &output, io.Discard, BuildInfo{}, &cleanExecutor{})
		if (err == nil) != (name == "clean") {
			t.Fatalf("command %s: %v", name, err)
		}
	}
}

func TestPairingIsTopLevelAndScopesAreEnumerated(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"auth", "pairing", "list"}, {"pairing", "create", "--scope", "unknown"}} {
		err := runWithReader(t.Context(), args, io.Discard, io.Discard, BuildInfo{}, nil)
		if err == nil {
			t.Fatalf("accepted invalid arguments %v", args)
		}
		if args[0] == "pairing" && (!strings.Contains(err.Error(), "status") || !strings.Contains(err.Error(), "admin")) {
			t.Fatalf("scope error does not state allowed values: %v", err)
		}
	}
}

func TestSSHShellRequiresServerConfiguredRoots(t *testing.T) {
	t.Parallel()
	err := runWithReader(t.Context(), []string{"ssh-shell", "--config", "testdata/empty.toml", "--config-dir", t.TempDir()}, io.Discard, io.Discard, BuildInfo{}, nil)
	if err == nil || !strings.Contains(err.Error(), "ssh_shell.replication_roots") {
		t.Fatalf("ssh-shell error = %v, want missing server-side roots", err)
	}
}

func TestPairingImportReplaceFlag(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	credentials := filepath.Join(directory, "credentials.d")
	configPath := filepath.Join(directory, "config.toml")
	configBody := []byte("[paths]\nsocket_path = \"" + filepath.Join(directory, "control.sock") + "\"\ncredentials_dir = \"" + credentials + "\"\n")
	if err := os.WriteFile(configPath, configBody, 0o600); err != nil {
		t.Fatal(err)
	}
	writeBundle := func(t *testing.T, tokenID string) string {
		t.Helper()
		path := filepath.Join(directory, tokenID+".json")
		body := `{"version":1,"endpoint":"localhost:7443","trust_mode":"system","server_name":"localhost","token_id":"` + tokenID + `","token_secret":"` + strings.Repeat("cd", 32) + `","scopes":["replicate"]}`
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	base := []string{"pairing", "--config", configPath, "--config-dir", filepath.Join(directory, "config.d"), "import", "home-backup"}
	run := func(t *testing.T, args ...string) error {
		t.Helper()
		return runWithReader(t.Context(), append(slices.Clone(base), args...), io.Discard, io.Discard, BuildInfo{}, nil)
	}
	first, second := strings.Repeat("ab", 16), strings.Repeat("ef", 16)
	if err := run(t, writeBundle(t, first)); err != nil {
		t.Fatal(err)
	}
	if err := run(t, writeBundle(t, second)); err == nil {
		t.Fatal("import replaced an existing credential without --replace")
	}
	if err := run(t, "--replace", writeBundle(t, second)); err != nil {
		t.Fatal(err)
	}
	stored, err := os.ReadFile(filepath.Join(credentials, "home-backup.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(stored), second) {
		t.Fatalf("credential was not replaced: %s", stored)
	}
}
