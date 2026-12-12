package waypost

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"path/filepath"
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
	conn, err := new(net.Dialer).DialContext(ctx, "unix", filepath.Join(dir, "dial.sock"))
	if err != nil {
		return nil, err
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
	if err == nil && status != "OK\n" {
		err = fmt.Errorf("%s: %s", name, strings.TrimSpace(status))
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	return stream{conn.(*net.UnixConn), r}, nil
}
