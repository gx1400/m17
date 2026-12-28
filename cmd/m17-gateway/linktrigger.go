package main

// TEST ONLY, not for upstream: lets a running gateway be asked for a link
// change by writing a file, so PR 3 can be tried on real reflectors and
// hardware before there's a command for it. Write "M17-XXX C" to link or
// relink, or "unlink"; the gateway reads the file, deletes it and makes a
// request with reason remote.

import (
	"log"
	"os"
	"strings"
	"time"
)

func (g *Gateway) testTrigger() {
	path := os.Getenv("M17_LINK_TRIGGER")
	if path == "" {
		path = "/run/m17-gateway/link-request"
	}
	log.Printf("[WARN] TEST BUILD: link requests are read from %s", path)
	for {
		time.Sleep(250 * time.Millisecond)
		if g.done {
			return
		}
		b, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		os.Remove(path)
		f := strings.Fields(string(b))
		name, module := "", ""
		switch {
		case len(f) == 1 && f[0] == "unlink":
		case len(f) == 2:
			name, module = f[0], f[1]
		default:
			log.Printf("[WARN] TEST trigger: can't read %q", string(b))
			continue
		}
		log.Printf("[INFO] TEST trigger: request %q %q", name, module)
		if err := g.requestLink(name, module, reasonRemote); err != nil {
			log.Printf("[WARN] TEST trigger: refused: %v", err)
		}
	}
}
