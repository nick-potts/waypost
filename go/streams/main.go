// A host owns its current observation. Readers receive the snapshot first,
// then the latest value whenever it changes. A slow reader skips updates.
package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"

	wp "github.com/nick-potts/waypost/go"
)

type observation struct {
	sync.Mutex
	value   string
	changed chan struct{}
}

func (o *observation) publish(v string) {
	o.Lock()
	defer o.Unlock()
	o.value = v
	close(o.changed)
	o.changed = make(chan struct{})
}
func (o *observation) serve(c net.Conn, operator bool) {
	defer c.Close()
	in := bufio.NewScanner(c)
	if !in.Scan() {
		return
	}
	switch in.Text() {
	case "watch":
		done := make(chan struct{})
		go func() { io.Copy(io.Discard, c); close(done) }()
		for {
			o.Lock()
			v, changed := o.value, o.changed
			o.Unlock()
			if _, err := fmt.Fprintln(c, v); err != nil {
				return
			}
			select {
			case <-changed:
			case <-done:
				return
			}
		}
	case "inspect":
		o.Lock()
		v := o.value
		o.Unlock()
		fmt.Fprintln(c, v)
	case "session":
		if !operator {
			return
		}
		for in.Scan() {
			o.publish(in.Text())
			fmt.Fprintln(c, "installed", in.Text())
		}
	}
}
func main() {
	dir, name, op := os.Args[1], os.Args[2], os.Args[3]
	if name == "host" {
		o := &observation{value: op, changed: make(chan struct{})}
		for _, role := range []string{"operator", "read"} {
			path := filepath.Join(dir, role+".sock")
			l, err := net.Listen("unix", path)
			if err != nil {
				log.Fatal(err)
			}
			go func() {
				for {
					c, err := l.Accept()
					if err != nil {
						return
					}
					go o.serve(c, role == "operator")
				}
			}()
		}
		select {}
	}
	ctx := context.Background()
	visit, err := wp.Visit(ctx, dir, name)
	if err != nil {
		log.Fatal(err)
	}
	defer visit.Close()
	c, err := visit.Dial(ctx, name)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	fmt.Fprintln(c, op)
	if op == "session" {
		go func() { io.Copy(c, os.Stdin); c.(interface{ CloseWrite() error }).CloseWrite() }()
	}
	if _, err = io.Copy(os.Stdout, c); err != nil {
		log.Fatal(err)
	}
}
