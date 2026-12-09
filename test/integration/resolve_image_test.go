package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const (
	resolvedVersion = "20261201.633489"
	resolvedImage   = "Arch-Linux-x86_64-cloudimg-" + resolvedVersion + ".qcow2"
)

// signer is a throwaway OpenPGP key in its own GNUPGHOME.
type signer struct {
	home        string
	fingerprint string
}

func newSigner(t *testing.T, uid string) signer {
	t.Helper()
	// gpg-agent's socket lives in GNUPGHOME, and t.TempDir paths can pass the
	// socket path limit, so keep the home short.
	home, err := os.MkdirTemp("", "bz-gpg-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(home, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// t.Context is already cancelled when cleanups run.
		cmd := exec.CommandContext(context.Background(), "gpgconf", "--kill", "all")
		cmd.Env = append(os.Environ(), "GNUPGHOME="+home)
		_ = cmd.Run()
		_ = os.RemoveAll(home)
	})
	s := signer{home: home}
	s.gpg(t, nil, "--passphrase", "", "--quick-generate-key", uid, "ed25519", "sign", "never")
	for line := range strings.SplitSeq(string(s.gpg(t, nil, "--with-colons", "--list-secret-keys")), "\n") {
		if fields := strings.Split(line, ":"); fields[0] == "fpr" {
			s.fingerprint = fields[9]
			break
		}
	}
	if s.fingerprint == "" {
		t.Fatal("no fingerprint for the generated key")
	}
	return s
}

func (s signer) gpg(t *testing.T, stdin []byte, args ...string) []byte {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "gpg", append([]string{"--batch", "--quiet", "--pinentry-mode", "loopback"}, args...)...)
	cmd.Env = append(os.Environ(), "GNUPGHOME="+s.home)
	cmd.Stdin = bytes.NewReader(stdin)
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		if exitErr := (*exec.ExitError)(nil); errors.As(err, &exitErr) {
			stderr = exitErr.Stderr
		}
		t.Fatalf("gpg %v: %v: %s", args, err, stderr)
	}
	return out
}

func (s signer) armoredKey(t *testing.T) string {
	t.Helper()
	return string(s.gpg(t, nil, "--armor", "--export", s.fingerprint))
}

func (s signer) sign(t *testing.T, data []byte) []byte {
	t.Helper()
	return s.gpg(t, data, "--local-user", s.fingerprint, "--detach-sign", "--output", "-")
}

// mirror is what the fake mirror and key page serve; tests change one thing
// at a time from goodMirror.
type mirror struct {
	listing   string
	checksum  []byte
	signature []byte
	keyPage   string
}

func goodMirror(t *testing.T, s signer) mirror {
	t.Helper()
	sum := sha256.Sum256([]byte("image"))
	checksum := []byte(hex.EncodeToString(sum[:]) + "  " + resolvedImage + "\n")
	return mirror{
		listing:   imageListing(resolvedImage),
		checksum:  checksum,
		signature: s.sign(t, checksum),
		keyPage:   "# arch-boxes\n\nEvery release is signed with:\n```\n" + s.armoredKey(t) + "```\n",
	}
}

func imageListing(names ...string) string {
	var b strings.Builder
	b.WriteString("<html><body><pre><a href=\"../\">../</a>\n")
	for _, name := range names {
		for _, suffix := range []string{"", ".SHA256", ".SHA256.sig", ".sig"} {
			fmt.Fprintf(&b, "<a href=\"%s%s\">%s%s</a>\n", name, suffix, name, suffix)
		}
	}
	b.WriteString("<a href=\"Arch-Linux-x86_64-cloudimg.qcow2\">Arch-Linux-x86_64-cloudimg.qcow2</a>\n")
	b.WriteString("</pre></body></html>\n")
	return b.String()
}

func serve(t *testing.T, m mirror) *httptest.Server {
	t.Helper()
	base := "/images/v" + resolvedVersion + "/" + resolvedImage
	mux := http.NewServeMux()
	mux.HandleFunc("GET /images/latest/", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(m.listing))
	})
	mux.HandleFunc("GET "+base+".SHA256", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(m.checksum)
	})
	mux.HandleFunc("GET "+base+".SHA256.sig", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(m.signature)
	})
	mux.HandleFunc("GET /README.md", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(m.keyPage))
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

func resolve(t *testing.T, server *httptest.Server, fingerprint string) (string, error) {
	t.Helper()
	script := filepath.Join("targets", "cachyos", "resolve-image.sh")
	cmd := exec.CommandContext(t.Context(), "bash", script)
	cmd.Env = append(os.Environ(),
		"BOOMERANGZ_ARCH_IMAGE_INDEX="+server.URL+"/images",
		"BOOMERANGZ_ARCH_KEY_SOURCE="+server.URL+"/README.md",
		"BOOMERANGZ_ARCH_KEY_FINGERPRINT="+fingerprint,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return stderr.String(), err
	}
	return string(out), nil
}

// TestResolveImage pins what the CachyOS target accepts as its base image: the
// one dated image in the mirror's latest listing, and only when the pinned
// key signed its checksum. Every failure must stop the run; a resolver that
// printed an image anyway would boot whatever the mirror served.
func TestResolveImage(t *testing.T) {
	t.Parallel()
	pinned := newSigner(t, "arch-boxes test <arch-boxes@example.invalid>")
	other := newSigner(t, "impostor <impostor@example.invalid>")

	t.Run("signed by the pinned key", func(t *testing.T) {
		t.Parallel()
		m := goodMirror(t, pinned)
		server := serve(t, m)
		out, err := resolve(t, server, pinned.fingerprint)
		if err != nil {
			t.Fatalf("resolve failed: %v: %s", err, out)
		}
		sum := sha256.Sum256([]byte("image"))
		want := strings.Join([]string{
			resolvedImage,
			server.URL + "/images/v" + resolvedVersion + "/" + resolvedImage,
			hex.EncodeToString(sum[:]),
		}, "\n") + "\n"
		if out != want {
			t.Errorf("got %q, want %q", out, want)
		}
	})

	for _, tc := range []struct {
		name   string
		change func(t *testing.T, m *mirror)
		want   string
	}{
		{"checksum changed after signing", func(_ *testing.T, m *mirror) {
			m.checksum = bytes.Replace(m.checksum, []byte(m.checksum[:1]), []byte{'x'}, 1)
		}, "bad signature"},
		{"signed by another key", func(t *testing.T, m *mirror) {
			m.signature = other.sign(t, m.checksum)
		}, "bad signature"},
		{"another key on the page signed it", func(t *testing.T, m *mirror) {
			m.keyPage += "```\n" + other.armoredKey(t) + "```\n"
			m.signature = other.sign(t, m.checksum)
		}, "bad signature"},
		{"page lacks the pinned key", func(t *testing.T, m *mirror) {
			m.keyPage = "```\n" + other.armoredKey(t) + "```\n"
			m.signature = other.sign(t, m.checksum)
		}, "does not carry key"},
		{"no key on the page", func(_ *testing.T, m *mirror) {
			m.keyPage = "moved\n"
		}, "no public key block"},
		{"two dated images", func(_ *testing.T, m *mirror) {
			m.listing = imageListing(resolvedImage, "Arch-Linux-x86_64-cloudimg-20261115.625457.qcow2")
		}, "expected one dated cloud image"},
		{"no dated image", func(_ *testing.T, m *mirror) {
			m.listing = imageListing()
		}, "no dated cloud image"},
		{"checksum names another file", func(t *testing.T, m *mirror) {
			m.checksum = bytes.Replace(m.checksum, []byte(resolvedImage), []byte("other.qcow2"), 1)
			m.signature = pinned.sign(t, m.checksum)
		}, "unexpected checksum line"},
		{"checksum has two lines", func(t *testing.T, m *mirror) {
			m.checksum = append(m.checksum, m.checksum...)
			m.signature = pinned.sign(t, m.checksum)
		}, "expected one line"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := goodMirror(t, pinned)
			tc.change(t, &m)
			out, err := resolve(t, serve(t, m), pinned.fingerprint)
			if err == nil {
				t.Fatalf("resolve accepted the image: %s", out)
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("stderr %q does not mention %q", out, tc.want)
			}
		})
	}
}
