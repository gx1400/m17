package main

import (
	"errors"
	"log"
	"sync"
	"time"
)

// Link changes asked for while the gateway runs (the control service).
// A request is checked at once, then held until the channel is clear and
// applied by one goroutine (runLinkRequests) through setLink. A newer
// request replaces a held one. An immediate request doesn't wait.

// Errors for a request that is refused; nothing changes.
var (
	errUnknownReflector = errors.New("reflector not found in the host files")
	errBadReflector     = errors.New("not a valid reflector name and module")
)

// linkPoll is how often a held request rechecks the channel.
const linkPoll = 100 * time.Millisecond

// linkRequest is a requested link change. name "" unlinks.
type linkRequest struct {
	ID     uint64 `json:"id"`
	Name   string `json:"reflector,omitempty"`
	Module string `json:"module,omitempty"`
	Now    bool   `json:"now"`
	Reason string `json:"-"`
}

// linkResult is how the latest applied request ended.
type linkResult struct {
	ID    uint64    `json:"id"`
	Error string    `json:"error,omitempty"`
	At    time.Time `json:"at"`
}

// linkControl holds the requests. The zero value is ready to use.
type linkControl struct {
	mu      sync.Mutex
	seq     uint64
	pending *linkRequest
	last    *linkResult
	wake    chan struct{} // a request is waiting; buffered, one slot
	changed chan struct{} // closed, and replaced, on each change
	stop    chan struct{}
}

// init makes the channels; must be called with mu held.
func (lc *linkControl) init() {
	if lc.wake == nil {
		lc.wake = make(chan struct{}, 1)
		lc.changed = make(chan struct{})
		lc.stop = make(chan struct{})
	}
}

// notifyLocked wakes everyone waiting for a change; mu is held.
func (lc *linkControl) notifyLocked() {
	lc.init()
	close(lc.changed)
	lc.changed = make(chan struct{})
}

// linkChangedCh returns a channel that is closed at the next change of the
// link or of the requests.
func (g *Gateway) linkChangedCh() <-chan struct{} {
	g.lc.mu.Lock()
	defer g.lc.mu.Unlock()
	g.lc.init()
	return g.lc.changed
}

// notifyLink wakes those waiting for a change.
func (g *Gateway) notifyLink() {
	g.lc.mu.Lock()
	defer g.lc.mu.Unlock()
	g.lc.notifyLocked()
}

// checkLink checks a requested link: the reflector must be in a host file
// and the name and module a valid reflector address. name "" (unlink)
// always passes.
func (g *Gateway) checkLink(name, module string) error {
	if name == "" {
		return nil
	}
	if _, ok := g.lookupReflector(name); !ok {
		return errUnknownReflector
	}
	if err := checkReflector(name, module); err != nil {
		return errBadReflector
	}
	return nil
}

// requestLink asks for a link change, checked at once. The change is made
// when the channel is next clear, or at once if now. It returns the
// request, as held.
func (g *Gateway) requestLink(name, module string, now bool, reason string) (linkRequest, error) {
	if err := g.checkLink(name, module); err != nil {
		return linkRequest{}, err
	}
	g.lc.mu.Lock()
	defer g.lc.mu.Unlock()
	g.lc.init()
	g.lc.seq++
	r := linkRequest{ID: g.lc.seq, Name: name, Module: module, Now: now, Reason: reason}
	if p := g.lc.pending; p != nil {
		log.Printf("[INFO] Link request %d replaces request %d, not yet made", r.ID, p.ID)
	}
	g.lc.pending = &r
	select {
	case g.lc.wake <- struct{}{}:
	default:
	}
	g.lc.notifyLocked()
	return r, nil
}

// busy reports whether a link change now would cut something off: a local
// radio is transmitting (or only just stopped), a reflector stream is being
// relayed, or the gateway is transmitting something of its own. Timers, not
// the gateway state, so that a missed EOT can't hold a change forever.
func (g *Gateway) busy() bool {
	if g.localRFActive() || g.ownTX.Load() > 0 {
		return true
	}
	g.netStreamMutex.Lock()
	defer g.netStreamMutex.Unlock()
	return g.netStreamActive
}

// runLinkRequests applies held requests until stopLinkRequests.
func (g *Gateway) runLinkRequests() {
	g.lc.mu.Lock()
	g.lc.init()
	wake, stop := g.lc.wake, g.lc.stop
	g.lc.mu.Unlock()
	poll := time.NewTicker(linkPoll)
	defer poll.Stop()
	for {
		select {
		case <-stop:
			return
		case <-wake:
		case <-poll.C:
		}
		g.applyLinkRequest()
	}
}

// stopLinkRequests ends runLinkRequests. A held request is dropped.
func (g *Gateway) stopLinkRequests() {
	g.lc.mu.Lock()
	defer g.lc.mu.Unlock()
	g.lc.init()
	select {
	case <-g.lc.stop:
	default:
		close(g.lc.stop)
	}
}

// applyLinkRequest makes the held change, if there is one and it may be
// made now.
func (g *Gateway) applyLinkRequest() {
	g.lc.mu.Lock()
	r := g.lc.pending
	g.lc.mu.Unlock()
	if r == nil || (!r.Now && g.busy()) {
		return
	}
	g.lc.mu.Lock()
	if g.lc.pending != r { // replaced meanwhile; the next round takes it
		g.lc.mu.Unlock()
		return
	}
	g.lc.pending = nil
	g.lc.mu.Unlock()

	err := g.setLink(r.Name, r.Module, r.Reason)
	res := &linkResult{ID: r.ID, At: time.Now()}
	if err != nil {
		res.Error = err.Error()
		log.Printf("[WARN] Link request %d failed: %v", r.ID, err)
	}
	g.lc.mu.Lock()
	g.lc.last = res
	g.lc.notifyLocked()
	g.lc.mu.Unlock()
}

// linkState is the link as the control service reports it.
type linkState struct {
	State     string       `json:"state"` // linked, linking, refused, unlinked
	Reflector string       `json:"reflector,omitempty"`
	Module    string       `json:"module,omitempty"`
	Legacy    *bool        `json:"legacy,omitempty"` // known once the probe has finished
	Pending   *linkRequest `json:"pending"`
	Last      *linkResult  `json:"last"`
	Busy      bool         `json:"busy"`
}

// linkSnapshot reports the link and the requests.
func (g *Gateway) linkSnapshot() linkState {
	g.lc.mu.Lock()
	var s linkState
	if g.lc.pending != nil {
		p := *g.lc.pending
		s.Pending = &p
	}
	if g.lc.last != nil {
		l := *g.lc.last
		s.Last = &l
	}
	g.lc.mu.Unlock()
	s.Busy = g.busy()
	c := g.inetClient.Load()
	if c == nil {
		s.State = "unlinked"
		return s
	}
	s.Reflector = c.Name
	if c.Module != 0 {
		s.Module = string(c.Module)
	}
	switch g.linkStatus() {
	case statusLinked:
		s.State = "linked"
		if known, legacy := c.Kind(); known {
			s.Legacy = &legacy
		}
	case statusLinking:
		s.State = "linking"
	default:
		s.State = "refused"
	}
	return s
}

// settled reports whether s has no change under way: no request held, and
// the link is up, refused or off.
func (s linkState) settled() bool {
	return s.Pending == nil && s.State != "linking"
}
