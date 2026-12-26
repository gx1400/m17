package main

import (
	"encoding/json"
	"log"
	"strings"
)

// MQTT commands: with [MQTT] Enable and Commands on (Commands is off by
// default, see docs/control-service.md#defaults), the gateway listens on
// <Name>/command, as MMDVMHost and the G4KLX gateways do, and answers each
// command with one JSON message on <Name>/response. A command is plain
// text, words separated by spaces, with an optional #<id> at the end that
// the answer echoes:
//
//	link <reflector> [module] [now] [#id]
//	unlink [now] [#id]
//	status [#id]
//	reflectors [filter] [#id]
//
// They do what the control socket's requests do, through the same calls
// (ctlapi.go), and their link changes are reported on <Name>/json like any
// other. Anyone who may publish to <Name>/command can change the link, so
// restrict it in the broker's ACL. See docs/m17-gateway-control-mqtt.md.

// mqttResponse is the answer on <Name>/response: the sender's id if it gave
// a valid one, the command it answers, then either the result or an error.
type mqttResponse struct {
	ID      string    `json:"id,omitempty"`
	Command string    `json:"command"`
	OK      bool      `json:"ok"`
	Result  any       `json:"result,omitempty"`
	Error   *ctlError `json:"error,omitempty"`
}

// mqttCommands answers commands with respond. Split from the MQTT client,
// so tests can drive it.
type mqttCommands struct {
	g       *Gateway
	respond func(payload []byte)
}

// mqttClient is the part of the MQTT publisher the commands use.
type mqttClient interface {
	Subscribe(suffix string, handler func(payload []byte))
	Publish(suffix string, payload []byte)
}

func startMQTTCommands(g *Gateway, c config) {
	if c.mqtt == nil {
		return
	}
	subscribeMQTTCommands(g, c.mqttCommands, c.mqtt)
}

// subscribeMQTTCommands listens on <Name>/command if on.
func subscribeMQTTCommands(g *Gateway, on bool, m mqttClient) {
	if !on {
		return
	}
	mc := &mqttCommands{g: g, respond: func(b []byte) { m.Publish("response", b) }}
	m.Subscribe("command", mc.handle)
}

const mqttUsage = "commands: link <reflector> [module] [now], unlink [now], status, reflectors [filter], each with an optional #<id>"

// maxMQTTIDLen bounds the #<id> a sender may add to a command.
const maxMQTTIDLen = 64

// validMQTTID: 1 to 64 characters from A-Z, a-z, 0-9, '.', '_' and '-'.
func validMQTTID(id string) bool {
	if len(id) == 0 || len(id) > maxMQTTIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '.', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

func (mc *mqttCommands) handle(payload []byte) {
	text := strings.TrimSpace(string(payload))
	if text == "" {
		// An empty message is how a retained one is cleared: not a
		// command, so no answer
		log.Printf("[DEBUG] MQTT: ignoring an empty command")
		return
	}
	r := mc.run(text)
	b, err := json.Marshal(r)
	if err != nil {
		log.Printf("[ERROR] MQTT: encoding the answer to %q: %v", text, err)
		return
	}
	mc.respond(b)
}

func (mc *mqttCommands) run(text string) mqttResponse {
	args := strings.Fields(text)
	// An optional #<id> is only ever the last word. It comes off before
	// the "now" check, so "link M17-M17 C now #x" works, and the answer
	// names the command without it.
	id := ""
	if n := len(args); n > 0 && strings.HasPrefix(args[n-1], "#") {
		tok := args[n-1]
		args = args[:n-1]
		text = strings.Join(args, " ")
		if !validMQTTID(tok[1:]) {
			// Not echoed: the gateway can't trust it
			log.Printf("[INFO] Control: invalid MQTT command id in %q", text)
			return mqttResponse{Command: text, Error: badRequest("invalid id: #<id> is 1 to 64 characters from A-Z, a-z, 0-9, '.', '_' and '-'")}
		}
		id = tok[1:]
	}
	r := mqttResponse{ID: id, Command: text}
	fail := func(e *ctlError) mqttResponse {
		r.Error = e
		return r
	}
	if len(args) == 0 {
		return fail(badRequest("empty command; " + mqttUsage))
	}
	verb := strings.ToLower(args[0])
	args = args[1:]
	// A trailing "now" changes the link at once, cutting a call off
	now := false
	if (verb == "link" || verb == "unlink") && len(args) > 0 && strings.EqualFold(args[len(args)-1], "now") {
		now = true
		args = args[:len(args)-1]
	}
	via := "MQTT"
	if id != "" {
		via = "MQTT #" + id
	}
	switch {
	case verb == "status" && len(args) == 0:
		r.OK, r.Result = true, mc.g.ctlStatus()
	case verb == "reflectors" && len(args) <= 1:
		q := ""
		if len(args) == 1 {
			q = args[0]
		}
		r.OK, r.Result = true, map[string]any{"reflectors": mc.g.ctlReflectors(q)}
	case verb == "link" && (len(args) == 1 || len(args) == 2):
		module := ""
		if len(args) == 2 {
			module = args[1]
		}
		a, e := mc.g.ctlLink(args[0], module, now, via)
		if e != nil {
			return fail(e)
		}
		r.OK, r.Result = true, a
	case verb == "unlink" && len(args) == 0:
		a, e := mc.g.ctlUnlink(now, via)
		if e != nil {
			return fail(e)
		}
		r.OK, r.Result = true, a
	default:
		log.Printf("[INFO] Control: invalid MQTT command %q from %s", text, via)
		return fail(badRequest("invalid command; " + mqttUsage))
	}
	return r
}
