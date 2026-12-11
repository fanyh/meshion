package meshion

import (
	"errors"
	"testing"
	"time"
)

func TestRemoteHooksUnavailable(t *testing.T) {
	remote.Store(nil)
	t.Cleanup(func() { remote.Store(nil) })
	a := &tallyActor{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { Kill(h) })

	if err := a.RSend("node", "echo", 1); !errors.Is(err, ErrNoService) {
		t.Fatalf("RSend without hook: %v", err)
	}
	if v, err := a.RCall("node", "echo", 1, time.Second); !errors.Is(err, ErrNoService) || v != nil {
		t.Fatalf("RCall without hook: value=%v err=%v", v, err)
	}
}

func TestRemoteHookDelegation(t *testing.T) {
	t.Cleanup(func() { remote.Store(nil) })
	hookErr := errors.New("hook failure")
	var node string
	var gotTimeout time.Duration
	EnableRemote(RemoteHook{
		Send: func(n string, target any, msg any) error {
			node = n
			return hookErr
		},
		Call: func(n string, target any, msg any, timeout time.Duration) (any, error) {
			node, gotTimeout = n, timeout
			return "remote-reply", hookErr
		},
	})
	a := &tallyActor{}
	h, err := New(a)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { Kill(h) })

	if err := a.RSend("node-a", "echo", "x"); !errors.Is(err, hookErr) || node != "node-a" {
		t.Fatalf("RSend delegation: node=%q err=%v", node, err)
	}
	v, err := a.RCall("node-b", "echo", "x", 3*time.Second)
	if !errors.Is(err, hookErr) || v != "remote-reply" || node != "node-b" || gotTimeout != 3*time.Second {
		t.Fatalf("RCall delegation: value=%v node=%q timeout=%v err=%v", v, node, gotTimeout, err)
	}

	EnableRemote(RemoteHook{})
	if err := a.RSend("node", "echo", 1); !errors.Is(err, ErrNoService) {
		t.Fatalf("RSend with empty hook: %v", err)
	}
	if _, err := a.RCall("node", "echo", 1, time.Second); !errors.Is(err, ErrNoService) {
		t.Fatalf("RCall with empty hook: %v", err)
	}
}
