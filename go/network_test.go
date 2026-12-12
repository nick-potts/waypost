package waypost

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAmendInvitation(t *testing.T) {
	if _, err := exec.LookPath("post"); err != nil {
		t.Skip("put post on PATH")
	}
	ctx := context.Background()
	admin := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if _, err := Key(ctx, admin); err != nil {
			t.Fatal(err)
		}
		key, err := Key(ctx, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if _, err = Admit(ctx, admin, name, key, "127.0.0.1:9901"); err != nil {
			t.Fatal(err)
		}
		if _, err = Admit(ctx, admin, "duplicate", key, "127.0.0.1:9902"); err == nil {
			t.Fatal("duplicate key admitted")
		}
	}
	data, err := Remove(ctx, admin, "a")
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Directory struct {
			Revision int
			Members  map[string]any
		}
	}
	if err = json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Directory.Revision != 3 || len(result.Directory.Members) != 1 || result.Directory.Members["b"] == nil {
		t.Fatal(string(data))
	}
	if _, err := Visit(ctx, admin, "a"); err == nil || !strings.Contains(err.Error(), "unknown destination") {
		t.Fatalf("removed entry should explain failed visit: %v", err)
	}
}

func TestAssignmentSurvivesAnOfflineOwner(t *testing.T) {
	if _, err := exec.LookPath("post"); err != nil {
		t.Skip("put post on PATH")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, member := t.TempDir(), t.TempDir()
	if _, err := Key(ctx, admin); err != nil {
		t.Fatal(err)
	}
	add := func(dir, name, assignment string) []byte {
		t.Helper()
		key, err := Key(ctx, dir)
		if err != nil {
			t.Fatal(err)
		}
		socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer socket.Close()
		data, err := Admit(ctx, admin, name, key, socket.LocalAddr().String(), assignment)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	add(member, "a", "first")
	invite := add(t.TempDir(), "b", "reserved")
	write := func(data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(member, "invite"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(bytes.Replace(invite, []byte("reserved"), []byte("modified"), 1))
	if child, err := start(ctx, "serve", member); err == nil {
		child.Close()
		t.Fatal("accepted a modified assignment")
	}
	write(invite)
	child, err := start(ctx, "serve", member)
	if err != nil {
		t.Fatal(err)
	}
	defer child.Close()
	node := Open(filepath.Join(member, "node.sock"))
	members, revision, err := node.Assignments(ctx, 0)
	if err != nil || len(members) != 2 || members["a"] != "first" || members["b"] != "reserved" {
		t.Fatal(members, err)
	}
	if _, err := node.Publish(ctx, "assignment", "changed"); err != nil {
		t.Fatal(err)
	}
	if _, err := Remove(ctx, admin, "b"); err != nil {
		t.Fatal(err)
	}
	visit, err := Visit(ctx, admin, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer visit.Close()
	assigned := visit.Assignments()
	if len(assigned) != 1 || assigned["a"] != "first" {
		t.Fatal(assigned)
	}
	delete(assigned, "a")
	other, err := Visit(ctx, admin, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	if names := visit.Names(); len(names) != 1 || names[0] != "a" {
		t.Fatal(names)
	}
	conn, err := visit.Dial(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	remaining, _, err := node.Assignments(ctx, revision)
	if err != nil || len(remaining) != 1 || remaining["a"] != "first" {
		t.Fatal(remaining, err)
	}
}
