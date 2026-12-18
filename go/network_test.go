package waypost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestAmendInvitation(t *testing.T) {
	requirePost(t)
	ctx := context.Background()
	admin := tempDir(t)
	for _, name := range []string{"a", "b"} {
		if _, err := Key(ctx, admin); err != nil {
			t.Fatal(err)
		}
		key, err := Key(ctx, tempDir(t))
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

// Without post on PATH, use the one this repository builds.
func TestMain(m *testing.M) {
	if _, err := exec.LookPath(binary); err != nil {
		if built, err := filepath.Abs("../target/debug"); err == nil {
			os.Setenv("PATH", built+string(os.PathListSeparator)+os.Getenv("PATH"))
		}
	}
	os.Exit(m.Run())
}

func requirePost(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath(binary); err != nil {
		t.Skip("run cargo build, or put post on PATH")
	}
}

// t.TempDir can exceed the Unix socket path limit on macOS.
func tempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "wp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// boot starts the machine in dir from a signed invitation, through Serve.
// The returned stop ends it early; otherwise the test does.
func boot(t *testing.T, ctx context.Context, dir string, invite []byte) (stop func() error, node *Node) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "invite"), invite, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(ctx)
	ready, done := make(chan struct{}), make(chan error, 1)
	go func() {
		done <- Serve(ctx, dir, func() error {
			close(ready)
			return nil
		})
	}()
	select {
	case <-ready:
	case err := <-done:
		cancel()
		t.Fatal(err)
	}
	stop = sync.OnceValue(func() error {
		cancel()
		if err := <-done; err != context.Canceled {
			return err
		}
		return nil
	})
	t.Cleanup(func() { stop() })
	return stop, Open(filepath.Join(dir, "node.sock"))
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

func TestAssignmentSurvivesAnOfflineOwner(t *testing.T) {
	requirePost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, member := tempDir(t), tempDir(t)
	if _, err := Key(ctx, admin); err != nil {
		t.Fatal(err)
	}
	admitLocal(t, ctx, admin, member, "a", "first")
	invite := admitLocal(t, ctx, admin, tempDir(t), "b", "reserved")
	modified := bytes.Replace(invite, []byte("reserved"), []byte("modified"), 1)
	if err := os.WriteFile(filepath.Join(member, "invite"), modified, 0600); err != nil {
		t.Fatal(err)
	}
	accepted := errors.New("accepted a modified assignment")
	if err := Serve(ctx, member, func() error { return accepted }); err == nil || err == accepted {
		t.Fatal(err)
	}
	_, node := boot(t, ctx, member, invite)
	members, revision, err := node.Assignments(ctx, 0)
	if err != nil || len(members) != 2 || members["a"] != "first" || members["b"] != "reserved" {
		t.Fatal(members, err)
	}
	if _, err := node.Set(ctx, "assignment", "", "changed"); err != nil {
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

// An offline machine can recover the operator's directory through a survivor.
// The survivor has no operator key and cannot edit the assignment itself.
func TestRemovalThroughSurvivor(t *testing.T) {
	requirePost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	admin := tempDir(t)
	if _, err := Key(ctx, admin); err != nil {
		t.Fatal(err)
	}
	dirs := map[string]string{}
	var original []byte
	for _, name := range []string{"entry", "survivor", "late", "gone"} {
		dirs[name] = tempDir(t)
		original = admitLocal(t, ctx, admin, dirs[name], name, name)
	}
	entry, _ := boot(t, ctx, dirs["entry"], original)
	_, b := boot(t, ctx, dirs["survivor"], original)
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
	if err := entry(); err != nil {
		t.Fatal(err)
	}
	// The operator and the only entry it visited are gone. Start from the
	// previous signed directory, with no route to a newer copy except b.
	_, c := boot(t, ctx, dirs["late"], original)
	members, _, err := c.Assignments(ctx, before)
	if err != nil || len(members) != 3 || members["late"] != "late" || members["gone"] != "" {
		t.Fatal(members, err)
	}
	actual, err := os.ReadFile(filepath.Join(dirs["late"], "invite"))
	if err != nil || !bytes.Equal(bytes.TrimSpace(decision), actual) {
		t.Fatalf("survivor did not forward the original signed bytes: %v", err)
	}
}

// The Rust process and this package each spell the request and reply
// fields of node.sock. Nothing but this test holds the two together.
func TestObservationsOverTheLocalSocket(t *testing.T) {
	requirePost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, dir := tempDir(t), tempDir(t)
	if _, err := Key(ctx, admin); err != nil {
		t.Fatal(err)
	}
	_, node := boot(t, ctx, dir, admitLocal(t, ctx, admin, dir, "a", ""))
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	if id, err := node.Identity(ctx); err != nil || id != "a" {
		t.Fatal(id, err)
	}
	if names, err := node.Directory(ctx); err != nil || len(names) != 0 {
		t.Fatal(names, err)
	}
	if rtts, err := node.RTTs(ctx); err != nil || len(rtts) != 0 {
		t.Fatal(rtts, err)
	}
	set, err := node.Set(ctx, "topic", "k", "v")
	check(err)
	if want := (Change{Owner: "a", Topic: "topic", Key: "k", Version: set.Version, Value: "v"}); set != want || set.Version == 0 {
		t.Fatalf("%+v", set)
	}
	if got, err := node.Get(ctx, "a", "topic", "k"); err != nil || got == nil || *got != set {
		t.Fatal(got, err)
	}
	if got, err := node.Get(ctx, "a", "topic", "absent"); err != nil || got != nil {
		t.Fatal(got, err)
	}
	if got, err := node.Next(ctx, "a", "topic", 0); err != nil || got != set {
		t.Fatal(got, err)
	}
	snapshot, err := node.Changes(ctx, "topic", nil)
	check(err)
	if len(snapshot.Members) != 1 || snapshot.Members[0] != "a" || len(snapshot.Changes) != 1 || snapshot.Changes[0] != set || snapshot.Cursor == 0 {
		t.Fatalf("%+v", snapshot)
	}
	replaced, err := node.Replace(ctx, "topic", map[string]string{"k": "v", "n": "w"})
	check(err)
	if len(replaced) != 1 || replaced[0].Key != "n" || replaced[0].Value != "w" || replaced[0].Version <= set.Version {
		t.Fatalf("%+v", replaced)
	}
	deleted, err := node.Delete(ctx, "topic", "k")
	check(err)
	if deleted == nil || !deleted.Deleted || deleted.Key != "k" || deleted.Version <= replaced[0].Version {
		t.Fatalf("%+v", deleted)
	}
	if again, err := node.Delete(ctx, "topic", "k"); err != nil || again != nil {
		t.Fatal(again, err)
	}
	// The wait resumes from the snapshot: the new key, then the removal.
	later, err := node.Changes(ctx, "topic", &snapshot)
	check(err)
	if len(later.Changes) != 2 || later.Changes[0] != replaced[0] || later.Changes[1] != *deleted || later.Cursor <= snapshot.Cursor {
		t.Fatalf("%+v", later)
	}
	if emptied, err := node.Replace(ctx, "topic", nil); err != nil || len(emptied) != 1 || !emptied[0].Deleted {
		t.Fatal(emptied, err)
	}
	if got, err := node.Get(ctx, "a", "topic", "n"); err != nil || got != nil {
		t.Fatal(got, err)
	}
}
