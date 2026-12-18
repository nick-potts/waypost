package waypost

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPeerStreams(t *testing.T) {
	requirePost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	admin, a, b := tempDir(t), tempDir(t), tempDir(t)
	_, err := Key(ctx, admin)
	check(err)
	admitLocal(t, ctx, admin, a, "a", "first")
	admitLocal(t, ctx, admin, b, "b", "second")
	reader, err := Key(ctx, tempDir(t))
	check(err)
	invite, err := Share(ctx, admin, "hub", reader)
	check(err)
	_, one := boot(t, ctx, a, invite)
	_, two := boot(t, ctx, b, invite)
	listener, err := two.ListenPeers()
	check(err)
	defer listener.Close()
	deadline, _ := ctx.Deadline()
	check(listener.SetDeadline(deadline))
	for _, node := range []*Node{one, two} {
		peers, err := node.Peers(ctx, []string{})
		check(err)
		if len(peers) != 1 {
			t.Fatal(peers)
		}
	}
	// post says why there is no stream, instead of just closing.
	if c, err := one.DialPeer(ctx, "hub"); err == nil {
		c.Close()
		t.Fatal("reader accepted as a machine")
	} else if !strings.Contains(err.Error(), "peer is offline") {
		t.Fatal(err)
	}
	if err := Assign(ctx, a, map[string]string{"a": "other"}); err == nil {
		t.Fatal("ordinary machine changed an assignment")
	}
	if err := Assign(ctx, admin, map[string]string{"a": "other", "hub": "reader"}); err == nil {
		t.Fatal("assignment change accepted a reader")
	}
	connect := func(aAssignment string) *PeerConn {
		first, err := one.DialPeer(ctx, "b")
		check(err)
		t.Cleanup(func() { first.Close() })
		check(first.SetDeadline(deadline))
		data := []byte("first bytes\n\x00")
		_, err = first.Write(data)
		check(err)
		second, err := listener.AcceptPeer()
		check(err)
		t.Cleanup(func() { second.Close() })
		check(second.SetDeadline(deadline))
		if first.Name != "b" || first.Assignment != "second" || second.Name != "a" || second.Assignment != aAssignment || first.Revision != second.Revision {
			t.Fatal("missing or stale peer identity")
		}
		got := make([]byte, len(data))
		_, err = io.ReadFull(second, got)
		check(err)
		if !bytes.Equal(data, got) {
			t.Fatal("leading bytes lost")
		}
		_, err = second.Write(got)
		check(err)
		_, err = io.ReadFull(first, got)
		check(err)
		if !bytes.Equal(data, got) {
			t.Fatal("reply lost")
		}
		return second
	}
	old := connect("first")
	update := func() {
		visit, err := Visit(ctx, admin, "b")
		check(err)
		check(visit.Close())
	}
	check(Assign(ctx, admin, map[string]string{"a": "changed", "b": "second"}))
	check(Assign(ctx, admin, map[string]string{"a": "changed"}))
	update()
	for _, node := range []*Node{one, two} {
		members, rev, err := node.Assignments(ctx, old.Revision)
		check(err)
		if rev != old.Revision+1 || members["a"] != "changed" {
			t.Fatal(rev, members)
		}
	}
	closed := func(c net.Conn) {
		check(c.SetReadDeadline(time.Now().Add(2 * time.Second)))
		if _, err := c.Read(make([]byte, 1)); err == nil || os.IsTimeout(err) {
			t.Fatalf("old stream survived grant change: %v", err)
		}
	}
	closed(old)
	current := connect("changed")
	_, err = Remove(ctx, admin, "a")
	check(err)
	update()
	closed(current)
}
