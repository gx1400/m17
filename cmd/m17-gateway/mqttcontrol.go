package main

import (
	"encoding/json"
	"log"
	"strings"
)

// MQTT commands: with [MQTT] Enable and Commands on (Commands is on by
// default), the gateway listens on <Name>/command, as MMDVMHost and the
// G4KLX gateways do, and answers each command with one JSON message on
// <Name>/response. A command is plain text, words separated by spaces:
//
//	link <reflector> [module] [now]
//	unlink [now]
//	status
//	reflectors [filter]
//
// They do what the control socket's requests do, through the same calls
// (ctlapi.go), and their link changes are reported on <Name>/json like any
// other. Anyone who may publish to <Name>/command can change the link, so
// restrict it in the broker's ACL. See docs/m17-gateway-control.md.

// mqttResponse is the answer on <Name>/response: the command it answers,
// then either the result or an error.
type mqttResponse struct {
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

func startMQTTCommands(g *Gateway, c config) {
	if c.mqtt == nil || !c.mqttCommands {
		return
	}
	mc := &mqttCommands{g: g, respond: func(b []byte) { c.mqtt.Publish("response", b) }}
	c.mqtt.Subscribe("command", mc.handle)
}

const mqttUsage = "commands: link <reflector> [module] [now], unlink [now], status, reflectors [filter]"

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
	r := mqttResponse{Command: text}
	fail := func(e *ctlError) mqttResponse {
		r.Error = e
		return r
	}
	args := strings.Fields(text)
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
	const via = "MQTT"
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
		log.Printf("[INFO] Control: invalid MQTT command %q", text)
		return fail(badRequest("invalid command; " + mqttUsage))
	}
	return r
}
