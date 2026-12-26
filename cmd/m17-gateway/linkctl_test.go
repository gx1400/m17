package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jancona/m17"
	"github.com/jancona/m17/inet"
)

// linkReporter records link reports as "action reason reflector module".
type linkReporter struct {
	nopReporter
	mu    sync.Mutex
	links []string
}

func (r *linkReporter) link(action, reason, refl string, m byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	mod := ""
	if m != 0 {
		mod = " " + string(m)
	}
	r.links = append(r.links, strings.TrimSpace(fmt.Sprintf("%s %s %s%s", action, reason, refl, mod)))
}

func (r *linkReporter) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.links)
}

func (r *linkReporter) has(s string) bool { return slices.Contains(r.got(), s) }

func reflectorPort(r *fakeReflector) uint { return uint(r.conn.LocalAddr().(*net.UDPAddr).Port) }

// controlGateway is a gateway that runs link requests, with M17-AAA and
// M17-BBB (two fake reflectors) in its host file, linked to M17-AAA C.
func controlGateway(t *testing.T) (*Gateway, *linkReporter, string) {
	t.Helper()
	a, b := newFakeReflector(t, true), newFakeReflector(t, true)
	hf := filepath.Join(t.TempDir(), "M17Hosts.txt")
	writeFile(t, hf, fmt.Sprintf("M17-AAA 127.0.0.1 %d\nM17-BBB 127.0.0.1 %d\n", reflectorPort(a), reflectorPort(b)))
	hosts, err := inet.NewHostfile(hf)
	if err != nil {
		t.Fatal(err)
	}
	r := &linkReporter{}
	g := &Gateway{modem: &capturingModem{}, state: Idle, callsign: "N1ADJ G", rep: r,
		rxHoldoff: 200 * time.Millisecond, hostfile: hosts,
		packetQueue: make(chan func() error, packetQueueLen)}
	cs, err := m17.EncodeCallsign(g.callsign)
	if err != nil {
		t.Fatal(err)
	}
	g.encodedCallsign = *cs
	g.setHostfiles(hf, "")
	go g.sendPackets()
	go g.runLinkRequests()
	t.Cleanup(func() {
		g.stopLinkRequests()
		if c := g.inetClient.Load(); c != nil {
			c.Close()
		}
		close(g.packetQueue)
	})
	if err := g.setLink("M17-AAA", "C", reasonStartup); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-AAA", "C")
	return g, r, hf
}

func writeFile(t *testing.T, path, s string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

// waitLink waits until the link is in state, to reflector and module.
func waitLink(t *testing.T, g *Gateway, state, refl, module string) linkState {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s := g.linkSnapshot()
		if s.State == state && s.Reflector == refl && s.Module == module && s.Pending == nil {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("link is %+v, want %s %s %s", s, state, refl, module)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// keepRFBusy has a local radio transmitting for d.
func keepRFBusy(g *Gateway, d time.Duration) {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		g.rxHeard()
		time.Sleep(20 * time.Millisecond)
	}
}

// TestLinkRequestRelinks: a request moves the link to another reflector,
// reports the old link's end and the new one's start, and the old client's
// close isn't reported as the gateway stopping.
func TestLinkRequestRelinks(t *testing.T) {
	g, r, _ := controlGateway(t)
	if _, err := g.requestLink("M17-BBB", "D", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-BBB", "D")
	for _, want := range []string{"unlinked remote M17-AAA C", "linking remote M17-BBB D", "linking established M17-BBB D"} {
		if !r.has(want) {
			t.Errorf("no %q report in %q", want, r.got())
		}
	}
	if r.has("unlinked shutdown M17-AAA C") {
		t.Errorf("replaced client reported as stopping: %q", r.got())
	}
	if s := g.linkSnapshot(); s.Last == nil || s.Last.Error != "" {
		t.Errorf("last result %+v, want success", s.Last)
	}
}

// TestLinkRequestWaitsForIdle: a request made while a radio transmits is
// held until the channel is clear.
func TestLinkRequestWaitsForIdle(t *testing.T) {
	g, _, _ := controlGateway(t)
	done := make(chan struct{})
	go func() { keepRFBusy(g, 500*time.Millisecond); close(done) }()
	time.Sleep(50 * time.Millisecond)
	if _, err := g.requestLink("M17-BBB", "C", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if s := g.linkSnapshot(); s.Reflector != "M17-AAA" || s.Pending == nil || !s.Busy {
		t.Errorf("during RF: link %+v, want M17-AAA, the request held, busy", s)
	}
	<-done
	waitLink(t, g, "linked", "M17-BBB", "C")
}

// TestLinkRequestNow: an immediate request doesn't wait for the channel.
func TestLinkRequestNow(t *testing.T) {
	g, _, _ := controlGateway(t)
	go keepRFBusy(g, time.Second)
	time.Sleep(50 * time.Millisecond)
	if _, err := g.requestLink("M17-BBB", "C", true, reasonRemote); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	waitLink(t, g, "linked", "M17-BBB", "C")
	if time.Since(start) > 700*time.Millisecond {
		t.Errorf("immediate request waited for the channel")
	}
}

// TestLinkRequestLatestWins: of two requests held at once, only the later
// is made.
func TestLinkRequestLatestWins(t *testing.T) {
	g, r, _ := controlGateway(t)
	done := make(chan struct{})
	go func() { keepRFBusy(g, 400*time.Millisecond); close(done) }()
	time.Sleep(50 * time.Millisecond)
	if _, err := g.requestLink("M17-BBB", "C", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	second, err := g.requestLink("M17-AAA", "D", false, reasonRemote)
	if err != nil {
		t.Fatal(err)
	}
	<-done
	s := waitLink(t, g, "linked", "M17-AAA", "D")
	if r.has("linking remote M17-BBB C") {
		t.Errorf("replaced request was made: %q", r.got())
	}
	if s.Last == nil || s.Last.ID != second.ID {
		t.Errorf("last result %+v, want request %d", s.Last, second.ID)
	}
}

// TestLinkRequestRefused: an unknown reflector or a bad module is refused
// at once, and the link stays as it was.
func TestLinkRequestRefused(t *testing.T) {
	g, _, _ := controlGateway(t)
	for _, c := range []struct {
		name, module string
		want         error
	}{
		{"M17-ZZZ", "C", errUnknownReflector},
		{"M17-BBB", "c", errBadReflector},
		{"M17-BBB", "CC", errBadReflector},
	} {
		if _, err := g.requestLink(c.name, c.module, false, reasonRemote); !errors.Is(err, c.want) {
			t.Errorf("request %s %s: %v, want %v", c.name, c.module, err, c.want)
		}
	}
	time.Sleep(3 * linkPoll)
	if s := g.linkSnapshot(); s.Reflector != "M17-AAA" || s.Pending != nil || s.Last != nil {
		t.Errorf("after refused requests: %+v, want M17-AAA, nothing held or made", s)
	}
}

// TestUnlinkRequest: unlinking leaves the gateway RF only, and is reported.
func TestUnlinkRequest(t *testing.T) {
	g, r, _ := controlGateway(t)
	if _, err := g.requestLink("", "", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "unlinked", "", "")
	if g.inetClient.Load() != nil {
		t.Error("a client is left after unlinking")
	}
	if !r.has("unlinked remote M17-AAA C") {
		t.Errorf("no unlink report in %q", r.got())
	}
	// and links again from there
	if _, err := g.requestLink("M17-AAA", "C", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-AAA", "C")
}

// TestSameLinkRequest: asking for the current link changes nothing.
func TestSameLinkRequest(t *testing.T) {
	g, r, _ := controlGateway(t)
	before := len(r.got())
	c := g.inetClient.Load()
	if _, err := g.requestLink("M17-AAA", "C", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-AAA", "C")
	if g.inetClient.Load() != c || len(r.got()) != before {
		t.Errorf("relinked to the same reflector: %q", r.got()[before:])
	}
}

// TestHostfileReload: a reflector added to the host file while the gateway
// runs can be linked to, without a restart.
func TestHostfileReload(t *testing.T) {
	g, _, hf := controlGateway(t)
	if _, err := g.requestLink("M17-CCC", "A", false, reasonRemote); !errors.Is(err, errUnknownReflector) {
		t.Fatalf("M17-CCC before it's listed: %v", err)
	}
	c := newFakeReflector(t, true)
	data, err := os.ReadFile(hf)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, hf, string(data)+fmt.Sprintf("M17-CCC 127.0.0.1 %d\n", reflectorPort(c)))
	if _, err := g.requestLink("M17-CCC", "A", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-CCC", "A")
	names := []string{}
	for _, r := range g.reflectors() {
		names = append(names, r.Name)
	}
	if !slices.Equal(names, []string{"M17-AAA", "M17-BBB", "M17-CCC"}) {
		t.Errorf("reflectors %q", names)
	}
}

// TestSwitchAnnouncements: after a switch the new link is announced even
// when the old one ended with the same event, and an unlink is announced.
func TestSwitchAnnouncements(t *testing.T) {
	g, m := announcingGateway(t)
	g.startAnnouncing()
	g.linkEvent(inet.EventConnect, "M17-M17", 'C')
	waitAnnounced(t, g)
	g.linkSwitched(true)
	g.linkEvent(inet.EventConnect, "M17-M17", 'C')
	waitAnnounced(t, g)
	g.linkSwitched(false)
	waitAnnounced(t, g)
	want := []string{
		"callsign is_linked_to m17-m17 c",
		"callsign is_linked_to m17-m17 c",
		"callsign is_unlinked",
	}
	if got := spoken(m); !slices.Equal(got, want) {
		t.Errorf("spoke %q, want %q", got, want)
	}
}
