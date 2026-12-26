package main

import (
	"errors"
	"fmt"
	"log"
	"strings"
)

// The link control API that every control front end calls: the Unix
// socket service (control.go) and MQTT commands (mqttcontrol.go). Each
// front end only parses its own request format and encodes the answers;
// what a request means, what it may do and how it is logged live here, so
// the front ends can't drift apart.

// ctlError is a refused request. Code names it for programs; Status is the
// HTTP status the socket service answers with.
type ctlError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Status  int    `json:"-"`
}

func (e *ctlError) Error() string { return e.Code + ": " + e.Message }

func badRequest(msg string) *ctlError {
	return &ctlError{Code: "bad_request", Message: msg, Status: 400}
}

// statusAnswer is the status: the link, any change waiting, whether busy.
type statusAnswer struct {
	Callsign string `json:"callsign"`
	linkState
}

// linkAnswer is the answer to an accepted link change.
type linkAnswer struct {
	Request linkRequest  `json:"request"`
	Status  statusAnswer `json:"status"`
}

// ctlStatus is the current status.
func (g *Gateway) ctlStatus() statusAnswer {
	return statusAnswer{Callsign: g.callsign, linkState: g.linkSnapshot()}
}

// ctlReflectors lists the reflectors the gateway could link to, those whose
// names contain q (any case) when q isn't empty.
func (g *Gateway) ctlReflectors(q string) []listedReflector {
	q = strings.ToUpper(strings.TrimSpace(q))
	list := g.reflectors()
	if q == "" {
		return list
	}
	kept := list[:0]
	for _, refl := range list {
		if strings.Contains(strings.ToUpper(refl.Name), q) {
			kept = append(kept, refl)
		}
	}
	return kept
}

// ctlLink asks to link to reflector name, module module (empty name: use
// ctlUnlink). via names the front end and the caller, for the log.
func (g *Gateway) ctlLink(name, module string, now bool, via string) (linkAnswer, *ctlError) {
	name = strings.ToUpper(strings.TrimSpace(name))
	module = strings.ToUpper(strings.TrimSpace(module))
	if name == "" {
		return linkAnswer{}, badRequest("a reflector is required; to unlink, ask to unlink")
	}
	return g.ctlRequest(name, module, now, via)
}

// ctlUnlink asks to drop the link, leaving the gateway RF only.
func (g *Gateway) ctlUnlink(now bool, via string) (linkAnswer, *ctlError) {
	return g.ctlRequest("", "", now, via)
}

func (g *Gateway) ctlRequest(name, module string, now bool, via string) (linkAnswer, *ctlError) {
	what := "unlink"
	if name != "" {
		what = "link to " + reflectorName(name, moduleByte(module))
	}
	when := "when idle"
	if now {
		when = "now"
	}
	req, err := g.requestLink(name, module, now, reasonRemote)
	switch {
	case errors.Is(err, errUnknownReflector):
		log.Printf("[INFO] Control: refused %s from %s: not in the host files", what, via)
		return linkAnswer{}, &ctlError{Code: "unknown_reflector", Message: fmt.Sprintf("%s isn't in the host files", name), Status: 404}
	case errors.Is(err, errBadReflector):
		log.Printf("[INFO] Control: refused %s from %s: bad name or module", what, via)
		return linkAnswer{}, &ctlError{Code: "bad_reflector", Message: fmt.Sprintf("%q module %q isn't a valid reflector name and module (A-Z)", name, module), Status: 400}
	case err != nil:
		return linkAnswer{}, &ctlError{Code: "failed", Message: err.Error(), Status: 500}
	}
	log.Printf("[INFO] Control: request %d, %s %s, from %s", req.ID, what, when, via)
	return linkAnswer{Request: req, Status: g.ctlStatus()}, nil
}
