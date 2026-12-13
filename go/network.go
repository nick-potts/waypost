package waypost

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
)

func post(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "post", args...)
	data, err := cmd.Output()
	if e, ok := err.(*exec.ExitError); ok {
		return nil, fmt.Errorf("post %s: %s", args[0], bytes.TrimSpace(e.Stderr))
	}
	return bytes.TrimSpace(data), err
}

// Key creates a private identity if needed and returns its public key.
func Key(ctx context.Context, dir string) (string, error) {
	b, err := post(ctx, "key", dir)
	return string(b), err
}

// Admit signs the new directory and returns a public invitation for the machine.
// An optional public assignment is signed by the operator and travels with membership.
func Admit(ctx context.Context, dir, name, key, addr string, assignment ...string) ([]byte, error) {
	return post(ctx, append([]string{"admit", dir, name, key, addr, "machine"}, assignment...)...)
}

// Assign updates the public assignments of existing machines in one signed
// directory edit. Visit a member to distribute the changes.
func Assign(ctx context.Context, dir string, updates map[string]string) error {
	data, err := json.Marshal(updates)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "post", "assign", dir)
	cmd.Stdin = bytes.NewReader(data)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("post assign: %w: %s", err, bytes.TrimSpace(out))
	}
	return nil
}

// Remove signs a replacement directory. Visit a survivor to distribute it.
func Remove(ctx context.Context, dir, name string) ([]byte, error) {
	return post(ctx, "remove", dir, name)
}

// Serve runs the local endpoint until cancellation or a process error.
func Serve(ctx context.Context, dir string, ready func() error) error {
	child, err := start(ctx, "serve", dir)
	if err != nil {
		return err
	}
	if ready != nil {
		if err = ready(); err != nil {
			child.Close()
			return err
		}
	}
	err = child.cmd.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// Share admits a reader. Only the application's read socket is exposed.
func Share(ctx context.Context, dir, name, key string) ([]byte, error) {
	return post(ctx, "admit", dir, name, key, "127.0.0.1:0", "reader")
}

// Reader returns the public key in the signed directory, or "" if absent.
func Reader(ctx context.Context, dir, name string) (string, error) {
	b, err := post(ctx, "reader", dir, name)
	return string(b), err
}
