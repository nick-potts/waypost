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
	"os"
	"os/exec"
	"slices"
	"strings"
)

// Session owns one temporary endpoint and the directory verified on entry.
type Session struct {
	cmd   *exec.Cmd
	input io.WriteCloser
	ready struct {
		Socket  string
		Members map[string]string
	}
}

// Visit introduces the caller to the network. Close the session when the command ends.
func Visit(ctx context.Context, dir, entry string) (*Session, error) {
	return start(ctx, "visit", dir, entry)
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

// Dial opens one full-duplex stream. The context bounds setup only.
func (s *Session) Dial(ctx context.Context, name string) (net.Conn, error) {
	if _, ok := s.ready.Members[name]; !ok {
		return nil, fmt.Errorf("unknown destination %q", name)
	}
	conn, err := new(net.Dialer).DialContext(ctx, "unix", s.ready.Socket)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	r := bufio.NewReader(conn)
	if _, err = fmt.Fprintln(conn, name); err == nil {
		var status string
		if status, err = r.ReadString('\n'); err == nil && status != "OK\n" {
			err = fmt.Errorf("%s: %s", name, strings.TrimSpace(status))
		}
	}
	if !stop() {
		err = ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	return stream{conn.(*net.UnixConn), r}, nil
}

func start(ctx context.Context, args ...string) (*Session, error) {
	cmd := exec.CommandContext(ctx, "post", append(args, "--attached")...)
	var failure bytes.Buffer
	cmd.Stderr = os.Stderr
	if args[0] == "visit" {
		// A caller can try another entry. Only the caller knows if the command failed.
		cmd.Stderr = &failure
	}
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
	s := &Session{cmd: cmd, input: input}
	if err := json.NewDecoder(out).Decode(&s.ready); err != nil {
		s.Close()
		if failure.Len() != 0 {
			return nil, fmt.Errorf("post visit: %s", strings.TrimSpace(failure.String()))
		}
		return nil, fmt.Errorf("post %s did not become ready: %w", args[0], err)
	}
	return s, nil
}

func (s *Session) Close() error {
	s.input.Close()
	return s.cmd.Wait()
}
