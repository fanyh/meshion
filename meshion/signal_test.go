package meshion

import "testing"

type signalProbe struct {
	ActorBase
	got chan Signal
}

func (p *signalProbe) OnInit() error       { p.got = make(chan Signal, 1); return nil }
func (*signalProbe) OnMessage(m *Message)  { m.Ret(m.Msg, nil) }
func (p *signalProbe) OnSignal(m *Message) { p.got <- m.Msg.(Signal) }

func TestSendSignalRunsOnSignalInline(t *testing.T) {
	p := &signalProbe{}
	h, err := New(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { Kill(h) })

	SendSignal(h, SigExit)
	select {
	case sig := <-p.got:
		if sig != SigExit {
			t.Fatalf("signal=%v", sig)
		}
	default:
		t.Fatal("OnSignal was not called inline")
	}
	if v, err := Call(h, "alive", 0); err != nil || v != "alive" {
		t.Fatalf("actor unusable after signal: value=%v err=%v", v, err)
	}
}

type panicSignal struct{ ActorBase }

func (*panicSignal) OnInit() error        { return nil }
func (*panicSignal) OnMessage(m *Message) { m.Ret("alive", nil) }
func (*panicSignal) OnSignal(*Message)    { panic("boom") }

func TestSendSignalRecoversPanic(t *testing.T) {
	p := &panicSignal{}
	h, err := New(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { Kill(h) })

	SendSignal(h, SigExit)
	if v, err := Call(h, "alive", 0); err != nil || v != "alive" {
		t.Fatalf("actor unusable after signal panic: value=%v err=%v", v, err)
	}
}
