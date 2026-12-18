package waypost

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"os/exec"
	"slices"
	"strings"
)

// binary is the Rust command behind every call in this package.
const binary = "post"

// child is a post process that runs until its input closes.
type child struct {
	cmd   *exec.Cmd
	input io.WriteCloser
}

// spawn starts post and decodes the one line it prints when ready.
func spawn(ctx context.Context, stderr io.Writer, ready any, args ...string) (*child, error) {
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Stderr = stderr
	input, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	c := &child{cmd, input}
	if err := json.NewDecoder(out).Decode(ready); err != nil {
		c.Close()
		return nil, fmt.Errorf("post %s did not become ready: %w", args[0], err)
	}
	return c, nil
}

func (c *child) Close() error {
	c.input.Close()
	return c.cmd.Wait()
}

// Session owns one temporary endpoint and the directory verified on entry.
type Session struct {
	*child
	ready struct {
		Socket  string
		Members map[string]string
	}
}

// Visit introduces the caller to the network. Close the session when the command ends.
func Visit(ctx context.Context, dir, entry string) (*Session, error) {
	s := new(Session)
	// A caller can try another entry. Only the caller knows if the command failed.
	var failure bytes.Buffer
	var err error
	if s.child, err = spawn(ctx, &failure, &s.ready, "visit", dir, entry); err != nil {
		if failure.Len() != 0 {
			return nil, fmt.Errorf("post visit: %s", strings.TrimSpace(failure.String()))
		}
		return nil, err
	}
	return s, nil
}

// Names lists machines from this visit's invitation, including offline ones.
func (s *Session) Names() []string {
	names := make([]string, 0, len(s.ready.Members))
	for name := range s.ready.Members {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// Assignments returns a copy of the signed machine directory.
func (s *Session) Assignments() map[string]string { return maps.Clone(s.ready.Members) }

type stream struct {
	*net.UnixConn
	reader *bufio.Reader
}

func (s stream) Read(p []byte) (int, error) { return s.reader.Read(p) }

// handshake dials a socket of the local post, sends one line and lets read
// take the reply. The context bounds this setup only.
func handshake(ctx context.Context, socket, line string, read func(stream) error) (net.Conn, error) {
	conn, err := new(net.Dialer).DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	s := stream{conn.(*net.UnixConn), bufio.NewReader(conn)}
	if _, err = fmt.Fprintln(conn, line); err == nil {
		err = read(s)
	}
	if !stop() {
		err = ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	return s, nil
}

// Dial opens one full-duplex stream. The context bounds setup only.
func (s *Session) Dial(ctx context.Context, name string) (net.Conn, error) {
	if _, ok := s.ready.Members[name]; !ok {
		return nil, fmt.Errorf("unknown destination %q", name)
	}
	return handshake(ctx, s.ready.Socket, name, func(c stream) error {
		status, err := c.reader.ReadString('\n')
		if err == nil && status != "OK\n" {
			err = fmt.Errorf("%s: %s", name, strings.TrimSpace(status))
		}
		return err
	})
}
