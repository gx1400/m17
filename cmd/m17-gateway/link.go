package main

import (
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"time"

	"github.com/jancona/m17"
	"github.com/jancona/m17/inet"
)

// The link to the reflector. Every change goes through setLink, whoever
// asks for it (startup, the control service): it resolves the name, makes a
// new client, swaps it in and closes the old one. Everything else reads the
// current client with g.inetClient.Load(), once per use, so a frame
// arriving during a switch goes to one client or the other, never to a
// closed one. A client that has been replaced is ignored: its events,
// packets and streams are dropped.

// errStopping refuses a link change once the gateway is stopping.
var errStopping = errors.New("the gateway is stopping")

// reflectorAddress is the current reflector's M17 address (its name and
// module), or nil when the gateway isn't linked.
func (g *Gateway) reflectorAddress() *m17.EncodedCallsign {
	if c := g.inetClient.Load(); c != nil {
		return c.EncodedName
	}
	return nil
}

// checkReflector checks a reflector name and module: the module is empty
// or one letter A-Z, and together they make a valid M17 address.
func checkReflector(name, module string) error {
	if len(module) > 1 || (len(module) == 1 && (module[0] < 'A' || module[0] > 'Z')) {
		return fmt.Errorf("module must be A-Z or empty, got %q", module)
	}
	return inet.ValidateReflector(name, module)
}

// fileStamp tells whether a file has changed since it was read.
type fileStamp struct {
	mod  time.Time
	size int64
}

func stampOf(path string) (fileStamp, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return fileStamp{}, err
	}
	return fileStamp{fi.ModTime(), fi.Size()}, nil
}

// setHostfiles records where the host files are, and stamps the copies
// already read, so that refreshHostfiles re-reads only changed files.
func (g *Gateway) setHostfiles(hostfile, override string) {
	g.hostsMutex.Lock()
	defer g.hostsMutex.Unlock()
	g.hostfilePath, g.overridePath = hostfile, override
	if hostfile != "" {
		g.hostfileStamp, _ = stampOf(hostfile)
	}
	if override != "" {
		g.overrideStamp, _ = stampOf(override)
	}
}

// refreshHostfiles re-reads a host file that has changed on disk since it
// was read, as installers and dashboards update them while the gateway
// runs. A file that can't be read now keeps its last good copy. It never
// changes the current link. Must be called with hostsMutex held.
func (g *Gateway) refreshHostfiles() {
	reload := func(path string, stamp *fileStamp, hf **inet.Hostfile) {
		if path == "" {
			return
		}
		s, err := stampOf(path)
		if err != nil || s == *stamp {
			return
		}
		n, err := inet.NewHostfile(path)
		if err != nil {
			log.Printf("[WARN] Keeping the last copy of host file %s: %v", path, err)
			*stamp = s // don't retry until it changes again
			return
		}
		log.Printf("[INFO] Host file %s changed: %d reflectors", path, len(n.Hosts))
		*stamp, *hf = s, n
	}
	reload(g.hostfilePath, &g.hostfileStamp, &g.hostfile)
	reload(g.overridePath, &g.overrideStamp, &g.overrideHostfile)
}

// lookupReflector finds a reflector by name, in the override host file
// first.
func (g *Gateway) lookupReflector(name string) (inet.Host, bool) {
	g.hostsMutex.Lock()
	defer g.hostsMutex.Unlock()
	g.refreshHostfiles()
	if g.overrideHostfile != nil {
		if h, ok := g.overrideHostfile.Hosts[name]; ok {
			return h, true
		}
	}
	if g.hostfile != nil {
		if h, ok := g.hostfile.Hosts[name]; ok {
			return h, true
		}
	}
	return inet.Host{}, false
}

// listedReflector is a reflector the gateway could link to.
type listedReflector struct {
	Name     string `json:"name"`
	Server   string `json:"server"`
	Port     uint   `json:"port"`
	Override bool   `json:"override,omitempty"` // from the override host file
}

// reflectors lists the reflectors in the host files, by name, an entry in
// the override file replacing one of the same name in the host file.
func (g *Gateway) reflectors() []listedReflector {
	g.hostsMutex.Lock()
	defer g.hostsMutex.Unlock()
	g.refreshHostfiles()
	byName := map[string]listedReflector{}
	if g.hostfile != nil {
		for n, h := range g.hostfile.Hosts {
			byName[n] = listedReflector{Name: n, Server: h.Server, Port: h.Port}
		}
	}
	if g.overrideHostfile != nil {
		for n, h := range g.overrideHostfile.Hosts {
			byName[n] = listedReflector{Name: n, Server: h.Server, Port: h.Port, Override: true}
		}
	}
	list := make([]listedReflector, 0, len(byName))
	for _, r := range byName {
		list = append(list, r)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list
}

// clientHandlers are the handlers of the client *c: they pass its events,
// packets and streams on only while it's the current client, so that a
// replaced client can neither change the link state nor key the radio.
func (g *Gateway) clientHandlers(c **inet.Client) (inet.EventFunc, func(m17.Packet) error, func(m17.StreamDatagram) error) {
	current := func() bool { return *c != nil && g.inetClient.Load() == *c }
	return func(event, name string, module byte) {
			if current() {
				g.linkEvent(event, name, module)
			}
		},
		func(p m17.Packet) error {
			if !current() {
				return nil
			}
			return g.queuePacket(p)
		},
		func(sd m17.StreamDatagram) error {
			if !current() {
				return nil
			}
			return g.TransmitVoiceStream(sd)
		}
}

// setLink links to reflector name, module module, replacing the current
// link, or unlinks when name is empty. reason is reported with the change:
// reasonStartup when the gateway starts, else why it was asked for. It
// returns an error, and changes nothing, when the name isn't in a host file
// or the name and module aren't a valid reflector address. Asking for the
// link the gateway already has, or is making, changes nothing.
func (g *Gateway) setLink(name, module, reason string) error {
	g.linkSetMu.Lock()
	defer g.linkSetMu.Unlock()
	if g.done {
		return errStopping
	}
	startup := reason == reasonStartup
	old := g.inetClient.Load()
	if name == "" {
		if startup {
			// No reflector: RF only. Nothing is sent to or received from
			// the network; local RF works as usual, and a duplex hotspot
			// repeats.
			log.Printf("[INFO] No reflector configured: RF only")
			g.report().link(linkUnlinked, reason, "", 0)
			return nil
		}
		if old == nil {
			return nil
		}
		g.inetClient.Store(nil)
		log.Printf("[INFO] Unlinking from reflector %s (%s): RF only", reflectorName(old.Name, old.Module), reason)
		g.report().link(linkUnlinked, reason, old.Name, old.Module)
		g.linkSwitched(false)
		old.Close() // replaced, so its Closed event is ignored
		return nil
	}
	h, ok := g.lookupReflector(name)
	if !ok {
		return fmt.Errorf("reflector %s not found", name)
	}
	if err := checkReflector(name, module); err != nil {
		return fmt.Errorf("error creating client: bad name/module: %v", err)
	}
	if old != nil && old.Name == name && old.Module == moduleByte(module) && g.linkStatus() != statusUnlinked {
		log.Printf("[INFO] Already linked or linking to reflector %s", reflectorName(name, old.Module))
		return nil
	}
	if old != nil {
		log.Printf("[INFO] Unlinking from reflector %s (%s)", reflectorName(old.Name, old.Module), reason)
		g.report().link(linkUnlinked, reason, old.Name, old.Module)
	}
	log.Printf("[INFO] Linking to reflector %s module %s at %s:%d", name, module, h.Server, h.Port)
	g.report().link(linkLinking, reason, name, moduleByte(module))
	var c *inet.Client
	events, packets, streams := g.clientHandlers(&c)
	c, err := inet.NewClient(name, h.Server, h.Port, module, g.callsign, events, packets, streams)
	if err != nil {
		return fmt.Errorf("error creating client: %v", err)
	}
	c.ProbeReflector = true
	g.inetClient.Store(c)
	if !startup {
		g.linkSwitched(true)
	}
	if old != nil {
		old.Close() // replaced, so its Closed event is ignored
	}
	if err := c.Connect(); err != nil {
		return fmt.Errorf("error connecting to %s %s:%d %s: %v", name, h.Server, h.Port, module, err)
	}
	return nil
}
