package main

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/ini.v1"
)

// fakeMQTTClient records what the commands subscribe to and publish.
type fakeMQTTClient struct {
	mu       sync.Mutex
	subs     []string
	handlers map[string]func([]byte)
	pubs     []string
}

func (f *fakeMQTTClient) Subscribe(suffix string, h func([]byte)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subs = append(f.subs, suffix)
	if f.handlers == nil {
		f.handlers = map[string]func([]byte){}
	}
	f.handlers[suffix] = h
}

func (f *fakeMQTTClient) Publish(suffix string, _ []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pubs = append(f.pubs, suffix)
}

// T1 TestMQTTCommandsDefaultOff: [MQTT] Enable=true with no Commands key
// takes no commands (no subscription to <Name>/command); Commands=true
// subscribes.
func TestMQTTCommandsDefaultOff(t *testing.T) {
	for _, tc := range []struct {
		extra string
		want  []string
	}{
		{"", nil},
		{"Commands=false\n", nil},
		{"Commands=true\n", []string{"command"}},
	} {
		cfg, err := ini.Load([]byte(validConfigForCommands + tc.extra))
		if err != nil {
			t.Fatal(err)
		}
		c, err := parseConfig(cfg, "", "", true)
		if err != nil {
			t.Fatalf("%q: %v", tc.extra, err)
		}
		f := &fakeMQTTClient{}
		subscribeMQTTCommands(&Gateway{}, c.mqttCommands, f)
		if !reflect.DeepEqual(f.subs, tc.want) {
			t.Errorf("%q: subscribed to %v, want %v", tc.extra, f.subs, tc.want)
		}
		if tc.want != nil {
			// The subscription answers on <Name>/response
			f.handlers["command"]([]byte("frobnicate #t1"))
			if !reflect.DeepEqual(f.pubs, []string{"response"}) {
				t.Errorf("%q: published to %v, want response", tc.extra, f.pubs)
			}
		}
	}
}

// sendRaw runs one command and returns the raw answer bytes.
func (h *mqttHarness) sendRaw(t *testing.T, cmd string) []byte {
	t.Helper()
	h.mu.Lock()
	n := len(h.sent)
	h.mu.Unlock()
	h.mc.handle([]byte(cmd))
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.sent) != n+1 {
		t.Fatalf("%q: %d answers, want 1", cmd, len(h.sent)-n)
	}
	return h.sent[n]
}

// topKeys decodes the top level of an answer, so a nested "id" (the link
// request's own number) isn't mistaken for the sender's.
func topKeys(t *testing.T, raw []byte) map[string]json.RawMessage {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("answer %s isn't JSON: %v", raw, err)
	}
	return m
}

func decode(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("answer %s isn't JSON: %v", raw, err)
	}
	return v
}

// waitSettled waits until no link change is pending or in progress.
func waitSettled(t *testing.T, g *Gateway) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s := g.linkSnapshot()
		if s.Pending == nil && s.State != "linking" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("link didn't settle: %+v", s)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// sameAnswer: the parts of an answer that don't change between two runs
// of the same command (link answers carry a fresh request number).
func sameAnswer(v map[string]any) map[string]any {
	out := map[string]any{"ok": v["ok"], "code": mqttErrCode(v)}
	r := result(v)
	if req, ok := r["request"].(map[string]any); ok {
		out["request"] = []any{req["reflector"], req["module"], req["now"]}
	} else if r != nil {
		out["result"] = r
	}
	return out
}

// T2 TestMQTTCommandID: every verb with a valid id is answered with that
// id, names the command without it, and does what it does without one.
func TestMQTTCommandID(t *testing.T) {
	h := newMQTTHarness(t)
	const id = "a.b_c-1"
	// Each command starts from the link start and ends at end
	type link struct{ state, refl, mod string }
	aaa, bbb, none := link{"linked", "M17-AAA", "C"}, link{"linked", "M17-BBB", "C"}, link{"unlinked", "", ""}
	setLink := func(l link) {
		t.Helper()
		if s := h.g.linkSnapshot(); s.State == l.state && s.Reflector == l.refl && s.Module == l.mod {
			return
		}
		if _, err := h.g.requestLink(l.refl, l.mod, true, reasonRemote); err != nil {
			t.Fatal(err)
		}
		waitLink(t, h.g, l.state, l.refl, l.mod)
	}
	for _, tc := range []struct {
		cmd        string
		start, end link
	}{
		{"status", aaa, aaa},
		{"reflectors", aaa, aaa},
		{"reflectors M17-", aaa, aaa},
		{"link M17-BBB C", aaa, bbb},
		{"link M17-AAA C now", bbb, aaa},
		{"unlink", aaa, none},
		{"unlink now", aaa, none},
	} {
		cmd := tc.cmd
		setLink(tc.start)
		plain := decode(t, h.sendRaw(t, cmd))
		waitLink(t, h.g, tc.end.state, tc.end.refl, tc.end.mod)
		setLink(tc.start)
		withID := decode(t, h.sendRaw(t, cmd+" #"+id))
		waitLink(t, h.g, tc.end.state, tc.end.refl, tc.end.mod)
		if withID["id"] != id {
			t.Errorf("%q #%s: id %v, want %q", cmd, id, withID["id"], id)
		}
		if withID["command"] != cmd {
			t.Errorf("%q #%s: command %v, want it without the id", cmd, id, withID["command"])
		}
		if a, b := sameAnswer(plain), sameAnswer(withID); !reflect.DeepEqual(a, b) || plain["ok"] != true {
			t.Errorf("%q: without id %v, with id %v", cmd, a, b)
		}
	}
}

// T3 TestMQTTCommandNoID: without a token the answer has no "id" key at
// all.
func TestMQTTCommandNoID(t *testing.T) {
	h := newMQTTHarness(t)
	for _, cmd := range []string{"status", "reflectors M17-", "link M17-BBB D", "link M17-ZZZ C", "unlink now", "frobnicate"} {
		raw := h.sendRaw(t, cmd)
		if _, ok := topKeys(t, raw)["id"]; ok {
			t.Errorf("%q: answer %s has an id", cmd, raw)
		}
		if !strings.HasPrefix(string(raw), `{"command":`) {
			t.Errorf("%q: answer %s doesn't start with command", cmd, raw)
		}
		waitSettled(t, h.g)
	}
}

// T4 TestMQTTCommandBadID: a badly formed id is bad_request, echoes no id
// and changes nothing.
func TestMQTTCommandBadID(t *testing.T) {
	h := newMQTTHarness(t)
	for _, tok := range []string{"#", "#" + strings.Repeat("x", 65), "#bad/id", "#ünï", "#a#b", "#a+b"} {
		for _, cmd := range []string{"status", "link M17-BBB D", "unlink now"} {
			raw := h.sendRaw(t, cmd+" "+tok)
			v := decode(t, raw)
			if v["ok"] != false || mqttErrCode(v) != "bad_request" {
				t.Errorf("%q %q: %s, want bad_request", cmd, tok, raw)
			}
			if _, ok := topKeys(t, raw)["id"]; ok {
				t.Errorf("%q %q: answer %s echoes an id", cmd, tok, raw)
			}
			if v["command"] != cmd {
				t.Errorf("%q %q: command %v", cmd, tok, v["command"])
			}
		}
	}
	// 64 characters is still fine
	long := strings.Repeat("y", 64)
	if v := decode(t, h.sendRaw(t, "status #"+long)); v["id"] != long || v["ok"] != true {
		t.Errorf("64-character id: %v", v)
	}
	time.Sleep(3 * linkPoll)
	if s := h.g.linkSnapshot(); s.Reflector != "M17-AAA" || s.Module != "C" || s.Pending != nil || s.Last != nil {
		t.Errorf("after bad ids: %+v", s)
	}
}

// T5 TestMQTTCommandIDOnRefusal: a valid id is echoed on refusals too.
func TestMQTTCommandIDOnRefusal(t *testing.T) {
	h := newMQTTHarness(t)
	for cmd, code := range map[string]string{
		"link M17-ZZZ C #r1":     "unknown_reflector",
		"link M17-BBB 1 #r1":     "bad_reflector",
		"unlink please #r1":      "bad_request",
		"frobnicate #r1":         "bad_request",
		"#r1":                    "bad_request",
		"link M17-ZZZ C now #r1": "unknown_reflector",
	} {
		v := decode(t, h.sendRaw(t, cmd))
		if v["ok"] != false || mqttErrCode(v) != code || v["id"] != "r1" {
			t.Errorf("%q: %v, want %s with id r1", cmd, v, code)
		}
	}
}

// T6 TestMQTTHandleDoesNotBlock: while the channel is busy, a link command
// is answered at once and the change waits until the channel is idle.
func TestMQTTHandleDoesNotBlock(t *testing.T) {
	h := newMQTTHarness(t)
	busy := 600 * time.Millisecond
	go keepRFBusy(h.g, busy)
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	raw := h.sendRaw(t, "link M17-BBB C #w1")
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Errorf("handle took %v while the channel was busy", d)
	}
	v := decode(t, raw)
	if v["ok"] != true || v["id"] != "w1" {
		t.Fatalf("answer %s", raw)
	}
	if s := h.g.linkSnapshot(); s.Reflector != "M17-AAA" || s.Pending == nil {
		t.Errorf("while busy: %+v, want still M17-AAA with the change pending", s)
	}
	waitLink(t, h.g, "linked", "M17-BBB", "C")
}

// T7 TestMQTTConcurrentIDs: 20 commands with ids at once get exactly one
// answer each.
func TestMQTTConcurrentIDs(t *testing.T) {
	h := newMQTTHarness(t)
	const n = 20
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := fmt.Sprintf("status #g%d", i)
			switch i % 3 {
			case 1:
				cmd = fmt.Sprintf("link M17-BBB D #g%d", i)
			case 2:
				cmd = fmt.Sprintf("reflectors M17- #g%d", i)
			}
			h.mc.handle([]byte(cmd))
		}()
	}
	wg.Wait()
	h.mu.Lock()
	sent := append([][]byte(nil), h.sent...)
	h.mu.Unlock()
	seen := map[string]int{}
	for _, raw := range sent {
		v := decode(t, raw)
		id, _ := v["id"].(string)
		seen[id]++
		if v["ok"] != true {
			t.Errorf("%s: not ok", raw)
		}
	}
	if len(sent) != n {
		t.Errorf("%d answers, want %d", len(sent), n)
	}
	for i := range n {
		if id := fmt.Sprintf("g%d", i); seen[id] != 1 {
			t.Errorf("id %s answered %d times", id, seen[id])
		}
	}
	waitLink(t, h.g, "linked", "M17-BBB", "D")
}
