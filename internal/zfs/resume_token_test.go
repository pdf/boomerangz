package zfs_test

import (
	"strings"
	"testing"

	"github.com/pdf/boomerangz/internal/testutil/zfstest"
	"github.com/pdf/boomerangz/internal/zfs"
)

func TestParseResumeTokenReadsSnapshotIdentity(t *testing.T) {
	t.Parallel()
	encoded := zfstest.ResumeToken(zfstest.ResumeTokenFields{FromGUID: 819792912093206482, ToGUID: 10750954483744099467, ToName: "zroot/data/home/pdf@boomerangz-20261209T035748.119478662Z-b90405a1"})
	token, err := zfs.ParseResumeToken(encoded)
	if err != nil {
		t.Fatal(err)
	}
	want := zfs.ResumeToken{FromGUID: 819792912093206482, ToGUID: 10750954483744099467, ToName: "zroot/data/home/pdf@boomerangz-20261209T035748.119478662Z-b90405a1"}
	if token != want {
		t.Fatalf("token=%+v, want %+v", token, want)
	}
}

func TestParseResumeTokenFullStreamHasNoBase(t *testing.T) {
	t.Parallel()
	token, err := zfs.ParseResumeToken(zfstest.ResumeToken(zfstest.ResumeTokenFields{ToGUID: 42, ToName: "tank/data@a"}))
	if err != nil || token.FromGUID != 0 || token.ToGUID != 42 {
		t.Fatalf("token=%+v err=%v", token, err)
	}
}

func TestParseResumeTokenRejectsDamage(t *testing.T) {
	t.Parallel()
	valid := zfstest.ResumeToken(zfstest.ResumeTokenFields{ToGUID: 42, ToName: "tank/data@a"})
	fields := strings.SplitN(valid, "-", 4)
	flipped := []byte(fields[3])
	if flipped[20] == 'a' {
		flipped[20] = 'b'
	} else {
		flipped[20] = 'a'
	}
	for name, token := range map[string]string{
		"opaque":        "1-resume-token",
		"version":       "2-" + strings.Join(fields[1:], "-"),
		"checksum":      fields[0] + "-0-" + fields[2] + "-" + fields[3],
		"payload":       fields[0] + "-" + fields[1] + "-" + fields[2] + "-" + string(flipped),
		"length":        fields[0] + "-" + fields[1] + "-1-" + fields[3],
		"missing guid":  zfstest.ResumeToken(zfstest.ResumeTokenFields{ToName: "tank/data@a"}),
		"truncated hex": fields[0] + "-" + fields[1] + "-" + fields[2] + "-" + fields[3][:len(fields[3])-1],
	} {
		if _, err := zfs.ParseResumeToken(token); err == nil {
			t.Errorf("%s: damaged token accepted", name)
		}
	}
}
