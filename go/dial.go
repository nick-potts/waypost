package waypost

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

type stream struct {
	*net.UnixConn
	reader *bufio.Reader
}

func (s stream) Read(p []byte) (int, error) { return s.reader.Read(p) }

// Dial opens one full-duplex stream. The context bounds setup only.
func Dial(ctx context.Context, dir, name string) (net.Conn, error) {
	if strings.ContainsAny(name, "\r\n") || name == "?" {
		return nil, fmt.Errorf("invalid destination")
	}
	conn, status, err := open(ctx, dir, name)
	if err != nil {
		return nil, err
	}
	if status != "OK" {
		conn.Close()
		return nil, fmt.Errorf("%s: %s", name, status)
	}
	return conn, nil
}

// Names lists machines from this visit's invitation, including offline ones.
func Names(ctx context.Context, dir string) ([]string, error) {
	entries, err := Assignments(ctx, dir)
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, err
}

// Assignments returns this visit's signed machine directory, including offline members.
func Assignments(ctx context.Context, dir string) (map[string]string, error) {
	conn, line, err := open(ctx, dir, "?")
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var names map[string]string
	err = json.Unmarshal([]byte(line), &names)
	return names, err
}

func open(ctx context.Context, dir, name string) (net.Conn, string, error) {
	conn, err := new(net.Dialer).DialContext(ctx, "unix", filepath.Join(dir, "dial.sock"))
	if err != nil {
		return nil, "", err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	r := bufio.NewReader(conn)
	var status string
	if _, err = fmt.Fprintln(conn, name); err == nil {
		status, err = r.ReadString('\n')
	}
	if !stop() {
		err = ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, "", err
	}
	return stream{conn.(*net.UnixConn), r}, strings.TrimSpace(status), nil
}

// Visit starts a temporary endpoint. Close it when the command ends.
// One visitor owns DIR at a time. Closing stdin also covers an abrupt CLI exit.
func Visit(ctx context.Context, dir, entry string) (io.Closer, error) {
	return start(ctx, "visit", dir, entry)
}
func start(ctx context.Context, args ...string) (*visit, error) {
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
	if line, err := bufio.NewReader(out).ReadString('\n'); err != nil || line != "ready\n" {
		input.Close()
		cmd.Wait()
		if failure.Len() != 0 {
			return nil, fmt.Errorf("post visit: %s", strings.TrimSpace(failure.String()))
		}
		return nil, fmt.Errorf("post %s did not become ready", args[0])
	}
	return &visit{cmd, input}, nil
}

type visit struct {
	cmd   *exec.Cmd
	input io.WriteCloser
}

func (v visit) Close() error {
	v.input.Close()
	return v.cmd.Wait()
}
