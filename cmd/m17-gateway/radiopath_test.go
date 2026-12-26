package main

import (
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jancona/m17"
	"github.com/jancona/m17/inet"
)

// Tests of the radio-path guards: each fails when its guard is removed
// (see the comment on each).

func voiceFrame(t *testing.T, src string, sid, fn uint16) m17.StreamDatagram {
	t.Helper()
	lsf, err := m17.NewLSF(m17.DestinationAll, src, m17.LSFTypeStream, m17.LSFDataTypeVoice, 0)
	if err != nil {
		t.Fatal(err)
	}
	return m17.NewStreamDatagram(sid, fn, &lsf, make([]byte, 16))
}

// heldFor checks that the request stays held (the link unchanged) for d.
func heldFor(t *testing.T, g *Gateway, d time.Duration, what string) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if s := g.linkSnapshot(); s.Pending == nil || s.Reflector != "M17-AAA" {
			t.Fatalf("%s: request made while busy: %+v", what, s)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestLinkRequestWaitsForReflectorStream: a request is held while a
// reflector stream is relayed, and goes through once the frames stop, even
// without a last frame (the 1 s backstop). Guard: netStreamActive in busy.
func TestLinkRequestWaitsForReflectorStream(t *testing.T) {
	g, _, _ := controlGateway(t)
	stop := make(chan struct{})
	go func() {
		for fn := uint16(0); ; fn++ {
			select {
			case <-stop:
				return
			default:
			}
			g.TransmitVoiceStream(voiceFrame(t, "W1AW", 0x4242, fn))
			time.Sleep(40 * time.Millisecond)
		}
	}()
	time.Sleep(100 * time.Millisecond)
	if _, err := g.requestLink("M17-BBB", "C", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	heldFor(t, g, 400*time.Millisecond, "during a reflector stream")
	close(stop) // no last frame
	stopped := time.Now()
	waitLink(t, g, "linked", "M17-BBB", "C")
	if d := time.Since(stopped); d < 800*time.Millisecond || d > 3*time.Second {
		t.Errorf("made %v after the stream stopped, want about 1 s (the backstop)", d)
	}
}

// TestLinkRequestWaitsForOwnVoice: a request is held while the gateway
// transmits something of its own, and goes through after. Guard: ownTX in
// busy.
func TestLinkRequestWaitsForOwnVoice(t *testing.T) {
	g, _, _ := controlGateway(t)
	release := g.holdVoice()
	if _, err := g.requestLink("M17-BBB", "C", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	heldFor(t, g, 400*time.Millisecond, "during the gateway's own voice")
	release()
	waitLink(t, g, "linked", "M17-BBB", "C")
}

// TestReplacedClientSilenced: after a switch, what the old client's
// handlers deliver reaches neither the modem nor the link state. Guard: the
// current() check in clientHandlers.
func TestReplacedClientSilenced(t *testing.T) {
	g, r, _ := controlGateway(t)
	old := g.inetClient.Load()
	events, packets, streams := g.clientHandlers(&old)
	if _, err := g.requestLink("M17-BBB", "C", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-BBB", "C")
	before := len(r.got())
	m := g.modem.(*capturingModem)
	for fn := uint16(0); fn < 3; fn++ {
		streams(voiceFrame(t, "W1AW", 0x5151, fn))
	}
	p, err := m17.NewPacket("@ALL", "W1AW", m17.PacketTypeSMS, []byte("hi\x00"))
	if err != nil {
		t.Fatal(err)
	}
	packets(*p)
	events(inet.EventDisconnect, old.Name, old.Module)
	time.Sleep(500 * time.Millisecond)
	m.mu.Lock()
	voice := len(m.voice)
	m.mu.Unlock()
	if voice != 0 || len(m.sent()) != 0 {
		t.Errorf("old client keyed the radio: %d voice frames, %d packets", voice, len(m.sent()))
	}
	if got := r.got()[before:]; len(got) != 0 {
		t.Errorf("old client's event reported: %q", got)
	}
	if s := g.linkSnapshot(); s.State != "linked" || s.Reflector != "M17-BBB" {
		t.Errorf("old client's event changed the link: %+v", s)
	}
}

// TestSwitchAnnouncedOnce: a switch and an unlink made through requestLink
// are each announced once, with the new link. Guard: linkSwitched(true)
// (not false) on a switch, and filtering the old client's close.
func TestSwitchAnnouncedOnce(t *testing.T) {
	g, m := announcingGateway(t)
	a, b := newFakeReflector(t, true), newFakeReflector(t, true)
	hf := filepath.Join(t.TempDir(), "M17Hosts.txt")
	writeFile(t, hf, fmt.Sprintf("M17-AAA 127.0.0.1 %d\nM17-BBB 127.0.0.1 %d\n", reflectorPort(a), reflectorPort(b)))
	hosts, err := inet.NewHostfile(hf)
	if err != nil {
		t.Fatal(err)
	}
	g.hostfile = hosts
	g.setHostfiles(hf, "")
	g.inetClient.Store(nil)
	for name, tag := range map[string]byte{"m17-aaa c": 0x20, "m17-bbb d": 0x21} {
		clip := make([]byte, 16)
		clip[0] = tag
		g.audioClips[name] = clip
	}
	testClips["m17-aaa c"], testClips["m17-bbb d"] = 0x20, 0x21
	t.Cleanup(func() { delete(testClips, "m17-aaa c"); delete(testClips, "m17-bbb d") })
	go g.runLinkRequests()
	t.Cleanup(func() {
		g.stopLinkRequests()
		if c := g.inetClient.Load(); c != nil {
			c.Close()
		}
	})
	if err := g.setLink("M17-AAA", "C", reasonStartup); err != nil {
		t.Fatal(err)
	}
	g.startAnnouncing()
	waitLink(t, g, "linked", "M17-AAA", "C")
	waitSpoken := func(n int) []string {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for len(spoken(m)) < n {
			if time.Now().After(deadline) {
				t.Fatalf("spoke %q, want %d announcements", spoken(m), n)
			}
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(300 * time.Millisecond) // and no more
		waitOwnVoice(t, g)
		return spoken(m)
	}
	start := waitSpoken(1)
	if !slices.Equal(start, []string{"callsign is_linked_to m17-aaa c"}) {
		t.Fatalf("at start spoke %q", start)
	}

	if _, err := g.requestLink("M17-BBB", "D", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-BBB", "D")
	if got := waitSpoken(2)[1:]; !slices.Equal(got, []string{"callsign is_linked_to m17-bbb d"}) {
		t.Errorf("switch spoke %q, want once is_linked_to m17-bbb d", got)
	}

	if _, err := g.requestLink("", "", false, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "unlinked", "", "")
	if got := waitSpoken(3)[2:]; !slices.Equal(got, []string{"callsign is_unlinked"}) {
		t.Errorf("unlink spoke %q, want once is_unlinked", got)
	}
}

// TestSwitchMidOverStaysOnOldReflector: a switch made during a local over
// (with now) doesn't send the rest of that over to the new reflector. Guard:
// rfClient in receivedRFStreamFrame.
func TestSwitchMidOverStaysOnOldReflector(t *testing.T) {
	a, b := newFakeReflector(t, true), newFakeReflector(t, true)
	g, _, hf := controlGateway(t)
	// a different size, so the change is seen whatever the clock resolution
	writeFile(t, hf, fmt.Sprintf("# new reflectors\nM17-AAA 127.0.0.1 %d\nM17-BBB 127.0.0.1 %d\n", reflectorPort(a), reflectorPort(b)))
	if err := g.setLink("M17-AAA", "D", reasonRemote); err != nil { // the new AAA
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-AAA", "D")
	lsf, err := m17.NewLSF(m17.DestinationAll, "N1ADJ", m17.LSFTypeStream, m17.LSFDataTypeVoice, 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 16)
	g.receivedRFLSF(lsf, 0)
	for fn := uint16(0); fn < 3; fn++ {
		g.receivedRFStreamFrame(lsf, payload, 0x1111, fn, 0)
	}
	if _, err := g.requestLink("M17-BBB", "C", true, reasonRemote); err != nil {
		t.Fatal(err)
	}
	waitLink(t, g, "linked", "M17-BBB", "C")
	for fn := uint16(3); fn < 6; fn++ {
		g.receivedRFStreamFrame(lsf, payload, 0x1111, fn, 0)
	}
	g.receivedRFStreamEOT(lsf, 0x1111, 5|0x8000, 0)
	time.Sleep(200 * time.Millisecond)
	if sa, _, _ := a.received(); len(sa) != 3 {
		t.Errorf("old reflector got %d frames, want the 3 before the switch", len(sa))
	}
	if sb, _, _ := b.received(); len(sb) != 0 {
		t.Errorf("new reflector got %d frames of the over that started before the switch", len(sb))
	}
	// the next over goes to the new reflector
	g.receivedRFLSF(lsf, 0)
	g.receivedRFStreamFrame(lsf, payload, 0x2222, 0x8000, 0)
	g.receivedRFStreamEOT(lsf, 0x2222, 0x8000, 0)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if sb, _, _ := b.received(); len(sb) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("next over didn't reach the new reflector")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestNoLinkChangeAfterClose: once the gateway is stopping, a link change
// is refused, so no client outlives the modem.
func TestNoLinkChangeAfterClose(t *testing.T) {
	g, _, _ := controlGateway(t)
	g.Close()
	if err := g.setLink("M17-BBB", "C", reasonRemote); err != errStopping {
		t.Errorf("setLink after Close: %v, want errStopping", err)
	}
	if c := g.inetClient.Load(); c != nil && c.Name == "M17-BBB" {
		t.Error("a new client was made after Close")
	}
}

// TestPutLinkTrailingData: a body with anything after the JSON object is
// refused.
func TestPutLinkTrailingData(t *testing.T) {
	_, _, c := startTestControl(t)
	req, _ := http.NewRequest("PUT", "http://m17-gateway/v1/link", strings.NewReader(`{"reflector":"M17-BBB","module":"C"} junk`))
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Errorf("trailing data: %d, want 400", resp.StatusCode)
	}
}
