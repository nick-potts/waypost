// Package waypost connects to the local Waypost machine.
package waypost

import (
	"context"
	"encoding/json"
	"errors"
	"net"
)

type Node struct{ socket string }

func Open(socket string) *Node { return &Node{socket} }

type Change struct {
	Owner    string   `json:"owner"`
	Name     string   `json:"name"`
	Version  uint64   `json:"version"`
	Value    string   `json:"value"`
	Required []string `json:"required"`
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
func (n *Node) Begin(ctx context.Context, name string, previous uint64, value string, required []string) (c Change, err error) {
	err = n.call(ctx, request{"op": "begin", "name": name, "previous": previous, "value": value, "required": required}, &c)
	return
}
func (n *Node) Applied(ctx context.Context, c Change) error {
	return n.call(ctx, request{"op": "applied", "change": c}, nil)
}
func (n *Node) Wait(ctx context.Context, c Change) error {
	return n.call(ctx, request{"op": "wait", "change": c}, nil)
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
