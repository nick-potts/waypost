package waypost

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// PeerConn identifies the machine at the other end using the local signed
// directory. A directory edit closes the stream. Check the new grant on retry.
type PeerConn struct {
	net.Conn   `json:"-"`
	Name       string
	Assignment string
	Revision   uint64
}

// readPeer takes the line post puts first on a peer stream: the identity
// of the other end, or the reason there is no stream.
func readPeer(c stream) (*PeerConn, error) {
	header := struct {
		*PeerConn
		Error string
	}{PeerConn: &PeerConn{Conn: c}}
	p := header.PeerConn
	line, err := c.reader.ReadBytes('\n')
	if err == nil {
		err = json.Unmarshal(line, &header)
	}
	if err == nil && header.Error != "" {
		err = errors.New(header.Error)
	}
	if err == nil && (p.Name == "" || p.Revision == 0) {
		err = errors.New("missing peer identity")
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

// DialPeer opens a stream on an existing machine link. The context bounds setup.
func (n *Node) DialPeer(ctx context.Context, name string) (*PeerConn, error) {
	if name == "" || strings.ContainsAny(name, "\r\n") {
		return nil, errors.New("invalid peer name")
	}
	var p *PeerConn
	_, err := handshake(ctx, n.socket, "peer "+name, func(c stream) (err error) {
		p, err = readPeer(c)
		return
	})
	if err != nil {
		return nil, fmt.Errorf("dial peer %q: %w", name, err)
	}
	return p, nil
}

// PeerListener accepts only authenticated machine streams from the local post.
type PeerListener struct{ *net.UnixListener }

// ListenPeers binds peer.sock in the private directory of this machine.
func (n *Node) ListenPeers() (*PeerListener, error) {
	addr := &net.UnixAddr{Name: filepath.Join(filepath.Dir(n.socket), "peer.sock"), Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if errors.Is(err, syscall.EADDRINUSE) && staleSocket(addr) {
		if err := os.Remove(addr.Name); err != nil {
			return nil, err
		}
		listener, err = net.ListenUnix("unix", addr)
	}
	if err != nil {
		return nil, err
	}
	return &PeerListener{listener}, nil
}

// Recover after a crash without displacing a running listener.
func staleSocket(addr *net.UnixAddr) bool {
	info, err := os.Lstat(addr.Name)
	if err != nil || info.Mode()&os.ModeSocket == 0 {
		return false
	}
	probe, err := net.DialUnix("unix", nil, addr)
	if err == nil {
		probe.Close()
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}

func (l *PeerListener) AcceptPeer() (*PeerConn, error) {
	c, err := l.AcceptUnix()
	if err != nil {
		return nil, err
	}
	p, err := readPeer(stream{c, bufio.NewReader(c)})
	if err != nil {
		c.Close()
		return nil, err
	}
	return p, nil
}
