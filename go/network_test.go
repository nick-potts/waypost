package waypost

import (
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
)

func TestAmendInvitation(t *testing.T) {
	if _, err := exec.LookPath("post"); err != nil {
		t.Skip("put post on PATH")
	}
	ctx := context.Background()
	admin := t.TempDir()
	for _, name := range []string{"a", "b"} {
		if _, err := Key(ctx, admin); err != nil {
			t.Fatal(err)
		}
		key, err := Key(ctx, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if _, err = Admit(ctx, admin, name, key, "127.0.0.1:9901"); err != nil {
			t.Fatal(err)
		}
		if _, err = Admit(ctx, admin, "duplicate", key, "127.0.0.1:9902"); err == nil {
			t.Fatal("duplicate key admitted")
		}
	}
	data, err := Remove(ctx, admin, "a")
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Directory struct {
			Revision int
			Members  map[string]any
		}
	}
	if err = json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Directory.Revision != 3 || len(result.Directory.Members) != 1 || result.Directory.Members["b"] == nil {
		t.Fatal(string(data))
	}
	if _, err := Visit(ctx, admin, "a"); err == nil || !strings.Contains(err.Error(), "unknown destination") {
		t.Fatalf("removed entry should explain failed visit: %v", err)
	}
}
