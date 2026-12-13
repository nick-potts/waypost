// Package waypost connects to the local Waypost machine.
package waypost

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"time"
)

type Node struct{ socket string }

func Open(socket string) *Node { return &Node{socket} }

type Change struct {
	Owner   string `json:"owner"`
	Name    string `json:"name"`
	Version uint64 `json:"version"`
	Value   string `json:"value"`
}
type request map[string]any

func (n *Node) call(ctx context.Context, req request, out any) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", n.socket)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if err = json.NewEncoder(conn).Encode(req); err != nil {
		return err
	}
	var reply struct {
		Error  string
		Result json.RawMessage
	}
	if err = json.NewDecoder(conn).Decode(&reply); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	if reply.Error != "" {
		return errors.New(reply.Error)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(reply.Result, out)
}
func (n *Node) Publish(ctx context.Context, name, value string) (c Change, err error) {
	err = n.call(ctx, request{"op": "publish", "name": name, "value": value}, &c)
	return
}
func (n *Node) Snapshot(ctx context.Context, owner, name string) (c *Change, err error) {
	err = n.call(ctx, request{"op": "snapshot", "owner": owner, "name": name}, &c)
	return
}
func (n *Node) Next(ctx context.Context, owner, name string, after uint64) (c Change, err error) {
	err = n.call(ctx, request{"op": "next", "owner": owner, "name": name, "after": after}, &c)
	return
}
func (n *Node) Identity(ctx context.Context) (id string, err error) {
	err = n.call(ctx, request{"op": "identity"}, &id)
	return
}

// Peers waits for the direct neighbour set to differ from previous. Pass nil for the initial read.
func (n *Node) Peers(ctx context.Context, previous []string) (peers []string, err error) {
	err = n.call(ctx, request{"op": "peers", "previous": previous}, &peers)
	return
}

// Assignments returns all admitted machines including self and their public
// operator-signed data. Pass zero to read now or the last revision to wait.
func (n *Node) Assignments(ctx context.Context, after uint64) (map[string]string, uint64, error) {
	var result struct {
		Revision uint64
		Members  map[string]string
	}
	err := n.call(ctx, request{"op": "assignments", "after": after}, &result)
	return result.Members, result.Revision, err
}

// Directory returns admitted machine names other than this machine.
func (n *Node) Directory(ctx context.Context) (names []string, err error) {
	err = n.call(ctx, request{"op": "directory"}, &names)
	return
}

// Changes returns the current membership and observations newer than known.
// Pass nil to read now, even on a single machine. A non-nil map waits for
// either to change. Include absent observations at version zero.
func (n *Node) Changes(ctx context.Context, name string, known map[string]uint64) ([]string, []Change, error) {
	var result struct {
		Members []string
		Changes []Change
	}
	err := n.call(ctx, request{"op": "changes", "name": name, "known": known}, &result)
	return result.Members, result.Changes, err
}

// RTTs returns the selected Iroh path's current estimate for each connected peer.
func (n *Node) RTTs(ctx context.Context) (rtts map[string]time.Duration, err error) {
	err = n.call(ctx, request{"op": "rtts"}, &rtts)
	return
}
