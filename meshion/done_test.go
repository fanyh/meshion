package meshion

import (
	"errors"
	"sync"
	"testing"
	"time"
)

type doneActor struct {
	ActorBase
	initFn    func() error
	releaseFn func() error
}

func (a *doneActor) OnInit() error {
	if a.initFn != nil {
		return a.initFn()
	}
	return nil
}

func (a *doneActor) OnRelease() error {
	if a.releaseFn != nil {
		return a.releaseFn()
	}
	return nil
}

func waitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("actor Done did not close")
	}
}

func TestDoneBroadcastAndLateSubscribe(t *testing.T) {
	h, err := New(&doneActor{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { Kill(h) })
	done := Done(h)
	if Done(h) != done {
		t.Fatal("live actor subscriptions must share the same channel")
	}
	select {
	case <-done:
		t.Fatal("live actor Done is already closed")
	default:
	}
	const listeners = 16
	ready := make(chan struct{}, listeners)
	notified := make(chan struct{}, listeners)
	for i := 0; i < listeners; i++ {
		go func() {
			ready <- struct{}{}
			<-done
			notified <- struct{}{}
		}()
	}
	for i := 0; i < listeners; i++ {
		<-ready
	}
	Kill(h)
	for i := 0; i < listeners; i++ {
		waitDone(t, notified)
	}
	waitDone(t, Done(h))
	waitDone(t, Done(0))
	releaseHandle(h)
}

func TestDoneWaitsForRelease(t *testing.T) {
	entered := make(chan struct{})
	gate := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(gate) })
	h, err := New(&doneActor{releaseFn: func() error {
		close(entered)
		<-gate
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	done := Done(h)
	t.Cleanup(func() { unblock(); Kill(h); waitDone(t, done) })
	if err := Alias(h, "done-release"); err != nil {
		t.Fatal(err)
	}
	Kill(h)
	waitDone(t, entered)
	select {
	case <-done:
		t.Fatal("Done must not close before OnRelease returns")
	default:
	}
	unblock()
	waitDone(t, done)
	if _, ok := Query("done-release"); ok {
		t.Fatal("alias must be removed before Done closes")
	}
}

func TestDoneAfterReleasePanic(t *testing.T) {
	h, err := New(&doneActor{releaseFn: func() error { panic("release panic") }})
	if err != nil {
		t.Fatal(err)
	}
	done := Done(h)
	Kill(h)
	waitDone(t, done)
}

func TestDoneAfterInitFailure(t *testing.T) {
	for _, panics := range []bool{false, true} {
		var observed <-chan struct{}
		failure := errors.New("init failure")
		a := &doneActor{}
		a.initFn = func() error {
			observed = Done(a.Self())
			if panics {
				panic("init panic")
			}
			return failure
		}
		h, err := New(a)
		if h != 0 || err == nil {
			t.Fatalf("failed New = (%d, %v)", h, err)
		}
		if panics && !errors.Is(err, ErrNewPanic) {
			t.Fatalf("panic error = %v", err)
		}
		waitDone(t, observed)
	}
}

func TestInitFailureReleasesAndSettlesQueuedCall(t *testing.T) {
	for _, panics := range []bool{false, true} {
		released := 0
		calls := make(chan error, 1)
		a := &doneActor{releaseFn: func() error { released++; return nil }}
		a.initFn = func() error {
			self := a.Self()
			go func() {
				_, err := Call(self, "ping", 0)
				calls <- err
			}()
			p, _ := queryByHandle(self)
			deadline := time.Now().Add(3 * time.Second)
			for p.m.length() == 0 {
				if time.Now().After(deadline) {
					return errors.New("call was not queued")
				}
				time.Sleep(time.Millisecond)
			}
			if panics {
				panic("init panic")
			}
			return errors.New("init failure")
		}
		if h, err := New(a); h != 0 || err == nil {
			t.Fatalf("failed New = (%d, %v)", h, err)
		}
		if released != 1 {
			t.Fatalf("OnRelease ran %d times, want 1", released)
		}
		select {
		case err := <-calls:
			if !errors.Is(err, ErrNoService) {
				t.Fatalf("queued Call = %v, want ErrNoService", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("queued Call hangs after OnInit failure")
		}
	}
}
