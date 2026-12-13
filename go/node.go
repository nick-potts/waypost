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

// Change is one owner's entry under a topic. A deleted entry keeps its
// version so every reader learns about the removal.
type Change struct {
	Owner   string `json:"owner"`
	Topic   string `json:"topic"`
	Key     string `json:"key"`
	Version uint64 `json:"version"`
	Value   string `json:"value"`
	Deleted bool   `json:"deleted"`
}

// Changes holds entries newer than a cursor. Pass it to Changes again to
// wait for the next batch. Drop entries whose owner left Members.
type Changes struct {
	Cursor  uint64   `json:"cursor"`
	Members []string `json:"members"`
	Changes []Change `json:"changes"`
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

// Set writes one entry owned by this machine. An identical value sends nothing.
func (n *Node) Set(ctx context.Context, topic, key, value string) (c Change, err error) {
	err = n.call(ctx, request{"op": "set", "topic": topic, "key": key, "value": value}, &c)
	return
}

// Delete removes one entry owned by this machine. It returns nil if the entry didn't exist.
func (n *Node) Delete(ctx context.Context, topic, key string) (c *Change, err error) {
	err = n.call(ctx, request{"op": "delete", "topic": topic, "key": key}, &c)
	return
}

// Replace makes this machine's entries under topic exactly entries. Only
// added, changed and removed keys travel to other machines.
func (n *Node) Replace(ctx context.Context, topic string, entries map[string]string) (changed []Change, err error) {
	if entries == nil {
		entries = map[string]string{}
	}
	err = n.call(ctx, request{"op": "replace", "topic": topic, "entries": entries}, &changed)
	return
}

// Get returns the current entry, or nil if it doesn't exist.
func (n *Node) Get(ctx context.Context, owner, topic, key string) (c *Change, err error) {
	err = n.call(ctx, request{"op": "get", "owner": owner, "topic": topic, "key": key}, &c)
	return
}

// Next waits for the first change from owner under topic after version after.
func (n *Node) Next(ctx context.Context, owner, topic string, after uint64) (c Change, err error) {
	err = n.call(ctx, request{"op": "next", "owner": owner, "topic": topic, "after": after}, &c)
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

// Changes returns every member's entries under topic, this machine included.
// Pass nil for a snapshot. Pass the previous result to wait for anything newer.
func (n *Node) Changes(ctx context.Context, topic string, previous *Changes) (result Changes, err error) {
	req := request{"op": "changes", "topic": topic}
	if previous != nil {
		req["cursor"] = previous.Cursor
		req["members"] = previous.Members
	}
	err = n.call(ctx, req, &result)
	return
}

// RTTs returns the selected Iroh path's current estimate for each connected peer.
func (n *Node) RTTs(ctx context.Context) (rtts map[string]time.Duration, err error) {
	err = n.call(ctx, request{"op": "rtts"}, &rtts)
	return
}
