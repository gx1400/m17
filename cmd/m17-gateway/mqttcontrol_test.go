package main

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/ini.v1"
)

// mqttHarness drives MQTT commands on a controlGateway and collects the
// answers that would go to <Name>/response.
type mqttHarness struct {
	g    *Gateway
	mc   *mqttCommands
	mu   sync.Mutex
	sent [][]byte
}

func newMQTTHarness(t *testing.T) *mqttHarness {
	t.Helper()
	g, _, _ := controlGateway(t)
	h := &mqttHarness{g: g}
	h.mc = &mqttCommands{g: g, respond: func(b []byte) {
		h.mu.Lock()
		h.sent = append(h.sent, b)
		h.mu.Unlock()
	}}
	return h
}

// send runs one command and returns the decoded answer.
func (h *mqttHarness) send(t *testing.T, cmd string) map[string]any {
	t.Helper()
	h.mc.handle([]byte(cmd))
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.sent) == 0 {
		t.Fatalf("%q: no answer", cmd)
	}
	var v map[string]any
	if err := json.Unmarshal(h.sent[len(h.sent)-1], &v); err != nil {
		t.Fatalf("%q: answer isn't JSON: %v", cmd, err)
	}
	if v["command"] != strings.TrimSpace(cmd) {
		t.Errorf("%q: answer names command %v", cmd, v["command"])
	}
	return v
}

func result(v map[string]any) map[string]any { r, _ := v["result"].(map[string]any); return r }

func mqttErrCode(v map[string]any) string {
	e, _ := v["error"].(map[string]any)
	s, _ := e["code"].(string)
	return s
}

// TestMQTTCommands: status, lookup, link, unlink and relink as MQTT
// commands, through the same link calls as the control socket.
func TestMQTTCommands(t *testing.T) {
	h := newMQTTHarness(t)
	v := h.send(t, "status")
	if v["ok"] != true || result(v)["state"] != "linked" || result(v)["reflector"] != "M17-AAA" {
		t.Errorf("status: %v", v)
	}
	v = h.send(t, "reflectors bbb")
	l, _ := result(v)["reflectors"].([]any)
	if v["ok"] != true || len(l) != 1 || l[0].(map[string]any)["name"] != "M17-BBB" {
		t.Errorf("reflectors: %v", v)
	}
	v = h.send(t, "Link m17-bbb d")
	if v["ok"] != true {
		t.Fatalf("link: %v", v)
	}
	req, _ := result(v)["request"].(map[string]any)
	if req["reflector"] != "M17-BBB" || req["module"] != "D" || req["now"] != false {
		t.Errorf("link request %v", req)
	}
	waitLink(t, h.g, "linked", "M17-BBB", "D")
	if v = h.send(t, "unlink"); v["ok"] != true {
		t.Fatalf("unlink: %v", v)
	}
	waitLink(t, h.g, "unlinked", "", "")
	if v = h.send(t, "  LINK M17-AAA C  "); v["ok"] != true {
		t.Fatalf("relink: %v", v)
	}
	waitLink(t, h.g, "linked", "M17-AAA", "C")
}

// TestMQTTCommandNow: a trailing "now" doesn't wait for the channel.
func TestMQTTCommandNow(t *testing.T) {
	h := newMQTTHarness(t)
	go keepRFBusy(h.g, time.Second)
	time.Sleep(50 * time.Millisecond)
	v := h.send(t, "link M17-BBB C now")
	if req, _ := result(v)["request"].(map[string]any); v["ok"] != true || req["now"] != true {
		t.Fatalf("link now: %v", v)
	}
	start := time.Now()
	waitLink(t, h.g, "linked", "M17-BBB", "C")
	if time.Since(start) > 700*time.Millisecond {
		t.Error("link now waited for the channel")
	}
	if v = h.send(t, "unlink now"); v["ok"] != true {
		t.Fatalf("unlink now: %v", v)
	}
	waitLink(t, h.g, "unlinked", "", "")
}

// TestMQTTCommandRefusals: bad commands are answered with an error and
// change nothing; the codes are the control socket's.
func TestMQTTCommandRefusals(t *testing.T) {
	h := newMQTTHarness(t)
	for cmd, code := range map[string]string{
		"link M17-ZZZ C":  "unknown_reflector",
		"link M17-BBB 1":  "bad_reflector",
		"link M17-BBB CC": "bad_reflector",
		"link":            "bad_request",
		"link now":        "bad_request",
		"link A B C D":    "bad_request",
		"unlink please":   "bad_request",
		"status now":      "bad_request",
		"reflectors a b":  "bad_request",
		"frobnicate":      "bad_request",
		"mode m17":        "bad_request",
	} {
		v := h.send(t, cmd)
		if v["ok"] != false || mqttErrCode(v) != code {
			t.Errorf("%q: %v, want error %s", cmd, v, code)
		}
	}
	time.Sleep(3 * linkPoll)
	if s := h.g.linkSnapshot(); s.Reflector != "M17-AAA" || s.Pending != nil || s.Last != nil {
		t.Errorf("after refusals: %+v", s)
	}
}

// TestMQTTEmptyIgnored: an empty message (clearing a retained one) gets no
// answer.
func TestMQTTEmptyIgnored(t *testing.T) {
	h := newMQTTHarness(t)
	h.mc.handle(nil)
	h.mc.handle([]byte("  \n"))
	if len(h.sent) != 0 {
		t.Errorf("answered an empty message: %q", h.sent)
	}
}

// TestMQTTAndSocketAgree: the same request gets the same answer from both
// front ends, since both call the same link API.
func TestMQTTAndSocketAgree(t *testing.T) {
	g, _, c := startTestControl(t)
	h := &mqttHarness{g: g}
	h.mc = &mqttCommands{g: g, respond: func(b []byte) { h.sent = append(h.sent, b) }}
	for _, tc := range []struct{ mqtt, body string }{
		{"link M17-ZZZ C", `{"reflector":"M17-ZZZ","module":"C"}`},
		{"link M17-BBB 9", `{"reflector":"M17-BBB","module":"9"}`},
	} {
		_, sv := call(t, c, "PUT", "/v1/link", tc.body)
		se, _ := sv["error"].(map[string]any)
		// T8: an id on the MQTT side changes neither code nor message
		for _, suffix := range []string{"", " #agree-1"} {
			h.mc.handle([]byte(tc.mqtt + suffix))
			var mv map[string]any
			if err := json.Unmarshal(h.sent[len(h.sent)-1], &mv); err != nil {
				t.Fatal(err)
			}
			me, _ := mv["error"].(map[string]any)
			if se["code"] != me["code"] || se["message"] != me["message"] || mv["command"] != tc.mqtt {
				t.Errorf("%s%s: socket %v, MQTT %v", tc.mqtt, suffix, se, mv)
			}
		}
	}
}

// TestMQTTCommandsConfig: [MQTT] Commands is off by default.
func TestMQTTCommandsConfig(t *testing.T) {
	for _, tc := range []struct {
		extra string
		want  bool
		bad   bool
	}{
		{"", false, false},
		{"Commands=false\n", false, false},
		{"Commands=true\n", true, false},
		{"Commands=perhaps\n", false, true},
	} {
		cfg, err := ini.Load([]byte(validConfigForCommands + tc.extra))
		if err != nil {
			t.Fatal(err)
		}
		c, err := parseConfig(cfg, "", "", true)
		if tc.bad {
			if err == nil || !strings.Contains(err.Error(), "MQTT Commands") {
				t.Errorf("%q: error %v, want one naming MQTT Commands", tc.extra, err)
			}
			continue
		}
		if c.mqttCommands != tc.want {
			t.Errorf("%q: Commands %v, want %v (error %v)", tc.extra, c.mqttCommands, tc.want, err)
		}
	}
}

const validConfigForCommands = `[General]
Callsign=N1ADJ G
[Radio]
RXFrequency=433475000
TXFrequency=433475000
FrequencyCorr=0
Duplex=false
[Modem]
Type=dummy
[Log]
Level=INFO
[MQTT]
Enable=true
`
