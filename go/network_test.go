package waypost

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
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

func admitLocal(t *testing.T, ctx context.Context, admin, dir, name, assignment string) []byte {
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

func TestLocalAssignments(t *testing.T) {
	if _, err := exec.LookPath("post"); err != nil {
		t.Skip("put post on PATH")
	}
	ctx := context.Background()
	admin, reader := t.TempDir(), t.TempDir()
	if _, err := Key(ctx, admin); err != nil {
		t.Fatal(err)
	}
	admitLocal(t, ctx, admin, t.TempDir(), "west", "blue")
	admitLocal(t, ctx, admin, t.TempDir(), "east", "green")
	key, err := Key(ctx, reader)
	if err != nil {
		t.Fatal(err)
	}
	invite, err := Share(ctx, admin, "observer", key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(reader, "invite")
	if err := os.WriteFile(path, invite, 0600); err != nil {
		t.Fatal(err)
	}
	members, err := LocalAssignments(ctx, reader)
	if err != nil || !maps.Equal(members, map[string]string{"east": "green", "west": "blue"}) {
		t.Fatal(members, err)
	}
	if err := os.WriteFile(path, bytes.Replace(invite, []byte("east"), []byte("north"), 1), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LocalAssignments(ctx, reader); err == nil {
		t.Fatal("accepted a modified invitation")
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
	admitLocal(t, ctx, admin, member, "a", "first")
	invite := admitLocal(t, ctx, admin, t.TempDir(), "b", "reserved")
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
	owners, _, err := node.Changes(ctx, "status", map[string]uint64{"b": 0})
	if err != nil || len(owners) != 0 {
		t.Fatal(owners, err)
	}
	// The initial read must also return when the machine is alone.
	owners, changes, err := node.Changes(ctx, "status", nil)
	if err != nil || len(owners) != 0 || len(changes) != 0 {
		t.Fatal(owners, changes, err)
	}
}

// An offline machine can recover the operator's directory through a survivor.
// The survivor has no operator key and cannot edit the assignment itself.
func TestRemovalThroughSurvivor(t *testing.T) {
	if _, err := exec.LookPath("post"); err != nil {
		t.Skip("put post on PATH")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	admin := t.TempDir()
	if _, err := Key(ctx, admin); err != nil {
		t.Fatal(err)
	}
	dirs := map[string]string{}
	var original []byte
	for _, name := range []string{"entry", "survivor", "late", "gone"} {
		dirs[name] = t.TempDir()
		original = admitLocal(t, ctx, admin, dirs[name], name, name)
	}
	boot := func(name string) (*Session, *Node) {
		t.Helper()
		dir := dirs[name]
		if err := os.WriteFile(filepath.Join(dir, "invite"), original, 0600); err != nil {
			t.Fatal(err)
		}
		child, err := start(ctx, "serve", dir)
		if err != nil {
			t.Fatal(err)
		}
		return child, Open(filepath.Join(dir, "node.sock"))
	}
	entry, _ := boot("entry")
	survivor, b := boot("survivor")
	defer survivor.Close()
	_, before, err := b.Assignments(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Remove(ctx, dirs["survivor"], "gone"); err == nil {
		t.Fatal("machine could sign an administrative change")
	}
	decision, err := Remove(ctx, admin, "gone")
	if err != nil {
		t.Fatal(err)
	}
	visit, err := Visit(ctx, admin, "entry")
	if err != nil {
		t.Fatal(err)
	}
	if err := visit.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Assignments(ctx, before); err != nil {
		t.Fatal(err)
	}
	if err := entry.Close(); err != nil {
		t.Fatal(err)
	}
	// The operator and the only entry it visited are gone. Start from the
	// previous signed directory, with no route to a newer copy except b.
	late, c := boot("late")
	defer late.Close()
	members, _, err := c.Assignments(ctx, before)
	if err != nil || len(members) != 3 || members["late"] != "late" || members["gone"] != "" {
		t.Fatal(members, err)
	}
	actual, err := os.ReadFile(filepath.Join(dirs["late"], "invite"))
	if err != nil || !bytes.Equal(bytes.TrimSpace(decision), actual) {
		t.Fatalf("survivor did not forward the original signed bytes: %v", err)
	}
}
