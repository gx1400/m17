package modem

import (
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/ini.v1"
)

// A fake UDP modem on loopback: it receives what the driver sends and sends
// datagrams back to the driver's bound address.
type fakeUDPModem struct {
	t    *testing.T
	conn *net.UDPConn
	peer *net.UDPAddr // the driver's bound address
}

func newFakeUDPModem(t *testing.T) *fakeUDPModem {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &fakeUDPModem{t: t, conn: c}
}

func (f *fakeUDPModem) addr() string { return f.conn.LocalAddr().String() }

func (f *fakeUDPModem) send(b []byte) {
	f.t.Helper()
	if _, err := f.conn.WriteToUDP(b, f.peer); err != nil {
		f.t.Fatal(err)
	}
}

// recv waits for one datagram from the driver.
func (f *fakeUDPModem) recv() []byte {
	f.t.Helper()
	b := make([]byte, 2048)
	f.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, from, err := f.conn.ReadFromUDP(b)
	if err != nil {
		f.t.Fatalf("fake modem: no datagram from the driver: %v", err)
	}
	if f.peer == nil {
		f.peer = from
	}
	return b[:n]
}

// freeLocal returns a loopback host:port that is free now.
func freeLocal(t *testing.T) string {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	a := c.LocalAddr().String()
	c.Close()
	return a
}

// openTestUDPPort opens a port to the fake modem and has the fake learn the
// driver's address from a first datagram.
func openTestUDPPort(t *testing.T, f *fakeUDPModem, silence time.Duration) *udpModemPort {
	t.Helper()
	p, err := openUDPModemPort(freeLocal(t), f.addr(), 20*time.Millisecond, silence)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	if _, err := p.Write([]byte{mmdvmFrameStart, 3, mmdvmGetVersion}); err != nil {
		t.Fatal(err)
	}
	if got := f.recv(); !bytes.Equal(got, []byte{mmdvmFrameStart, 3, mmdvmGetVersion}) {
		t.Fatalf("fake modem got % x", got)
	}
	return p
}

// readAll reads bytes one at a time, as getResponse does, until n bytes are in
// or reads stop returning data.
func readAll(t *testing.T, p *udpModemPort, n int) []byte {
	t.Helper()
	var out []byte
	deadline := time.Now().Add(2 * time.Second)
	for len(out) < n && time.Now().Before(deadline) {
		b := make([]byte, 1)
		k, err := p.Read(b)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		out = append(out, b[:k]...)
	}
	return out
}

// TestUDPPortByteStream: a byte-at-a-time reader gets every byte, whether a
// frame comes in one datagram, is split over two, or shares one with the
// next frame. (A plain 1-byte UDP read would drop the rest of the datagram.)
func TestUDPPortByteStream(t *testing.T) {
	f := newFakeUDPModem(t)
	p := openTestUDPPort(t, f, time.Minute)

	a := modemMsg(mmdvmM17Stream, bytes.Repeat([]byte{0xA5}, 49))
	b := modemMsg(mmdvmGetStatus, []byte{2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 10})
	c := modemMsg(mmdvmACK, []byte{mmdvmSetConfig})

	f.send(a)                                    // whole frame
	f.send(b[:5])                                // split frame...
	f.send(b[5:])                                // ...second half
	f.send(append(append([]byte{}, c...), a...)) // two frames in one datagram

	want := bytes.Join([][]byte{a, b, c, a}, nil)
	if got := readAll(t, p, len(want)); !bytes.Equal(got, want) {
		t.Fatalf("got % x\nwant % x", got, want)
	}
}

// TestUDPPortGetResponse: the driver's frame parser works over the UDP port,
// including a frame split over two datagrams.
func TestUDPPortGetResponse(t *testing.T) {
	f := newFakeUDPModem(t)
	p := openTestUDPPort(t, f, time.Minute)
	m := &MMDVM{port: p, sendCmds: make(chan []byte, 10), portName: "udp test"}

	msg := modemMsg(mmdvmM17LinkSetup, bytes.Repeat([]byte{0x3C}, 49))
	f.send(msg[:7])
	f.send(msg[7:])
	var typ byte
	var buf []byte
	var err error
	for i := 0; i < 100; i++ {
		typ, buf, err = m.getResponse()
		if err != ErrMMDVMReadTimeout {
			break
		}
	}
	if err != nil {
		t.Fatalf("getResponse: %v", err)
	}
	// getResponse returns the payload, after the start, length and type bytes.
	if typ != mmdvmM17LinkSetup || !bytes.Equal(buf, msg[3:]) {
		t.Fatalf("got type %02x % x, want %02x % x", typ, buf, mmdvmM17LinkSetup, msg[3:])
	}
}

// TestUDPPortIdle: with nothing to read, Read returns (0, nil) after the read
// timeout, as the serial port does, not an error that would make the driver
// think the modem is gone.
func TestUDPPortIdle(t *testing.T) {
	f := newFakeUDPModem(t)
	p := openTestUDPPort(t, f, time.Minute)
	start := time.Now()
	n, err := p.Read(make([]byte, 1))
	if n != 0 || err != nil {
		t.Fatalf("idle read = %d, %v; want 0, nil", n, err)
	}
	if d := time.Since(start); d < 15*time.Millisecond || d > time.Second {
		t.Errorf("idle read took %v, want about the 20 ms read timeout", d)
	}
}

// TestUDPPortIgnoresOtherSenders: the socket is connected to the modem's
// address, so a datagram from anywhere else never reaches the driver.
func TestUDPPortIgnoresOtherSenders(t *testing.T) {
	f := newFakeUDPModem(t)
	p := openTestUDPPort(t, f, time.Minute)

	other, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := other.WriteToUDP([]byte{0xE0, 4, 0x70, 0xFF}, f.peer); err != nil {
		t.Fatal(err)
	}
	f.send([]byte{0xE0, 3, mmdvmGetStatus})
	if got := readAll(t, p, 3); !bytes.Equal(got, []byte{0xE0, 3, mmdvmGetStatus}) {
		t.Fatalf("got % x, want only the modem's datagram", got)
	}
}

// TestUDPPortSilence: once heard, a modem that goes quiet for longer than
// the silence limit makes Read fail, so the driver's reconnect runs. Before
// the modem has been heard, silence is not an error (readVersion has its own
// deadline).
func TestUDPPortSilence(t *testing.T) {
	f := newFakeUDPModem(t)
	p := openTestUDPPort(t, f, 100*time.Millisecond)

	time.Sleep(150 * time.Millisecond)
	if n, err := p.Read(make([]byte, 1)); n != 0 || err != nil {
		t.Fatalf("before the modem was heard: read = %d, %v; want 0, nil", n, err)
	}

	f.send([]byte{0xE0})
	if n, err := p.Read(make([]byte, 1)); n != 1 || err != nil {
		t.Fatalf("read = %d, %v; want 1, nil", n, err)
	}
	time.Sleep(150 * time.Millisecond)
	_, err := p.Read(make([]byte, 1))
	if !errors.Is(err, errMMDVMUDPSilent) {
		t.Fatalf("after silence: err = %v, want errMMDVMUDPSilent", err)
	}
}

// TestUDPPortNothingListening: with nothing at the modem's address, writes
// don't fail (the kernel's ICMP "port unreachable" is not a broken port) and
// reads return no data.
func TestUDPPortNothingListening(t *testing.T) {
	p, err := openUDPModemPort(freeLocal(t), freeLocal(t), 20*time.Millisecond, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for i := 0; i < 3; i++ {
		if _, err := p.Write([]byte{mmdvmFrameStart, 3, mmdvmGetVersion}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		if n, err := p.Read(make([]byte, 1)); n != 0 || err != nil {
			t.Fatalf("read %d = %d, %v; want 0, nil", i, n, err)
		}
	}
}

// TestUDPPortClose: after Close, reads fail promptly, as modemReceive expects
// when Close() shuts the driver down.
func TestUDPPortClose(t *testing.T) {
	f := newFakeUDPModem(t)
	p := openTestUDPPort(t, f, time.Minute)
	p.Close()
	if _, err := p.Read(make([]byte, 1)); err == nil {
		t.Fatal("read after Close succeeded")
	}
}

func TestMMDVMPortConfig(t *testing.T) {
	tests := []struct {
		name    string
		cfg     string
		want    mmdvmPortSettings
		wantErr string
	}{
		{"uart", "Protocol=uart\nPort=/dev/ttyAMA0\nSpeed=115200",
			mmdvmPortSettings{protocol: "uart", port: "/dev/ttyAMA0", speed: 115200}, ""},
		{"uart needs Port", "Protocol=uart\nSpeed=115200", mmdvmPortSettings{}, "Port must have a value"},
		{"uart checks Speed", "Protocol=uart\nPort=/dev/ttyAMA0\nSpeed=1234", mmdvmPortSettings{}, "Speed value is 1234"},
		{"udp, MMDVM-IQ defaults", "Protocol=udp\nModemPort=3334\nLocalPort=3335",
			mmdvmPortSettings{protocol: "udp", local: "127.0.0.1:3335", remote: "127.0.0.1:3334"}, ""},
		{"udp with addresses", "Protocol=udp\nModemAddress=192.168.1.20\nModemPort=3334\nLocalAddress=0.0.0.0\nLocalPort=3335",
			mmdvmPortSettings{protocol: "udp", local: "0.0.0.0:3335", remote: "192.168.1.20:3334"}, ""},
		{"udp ignores Port and Speed", "Protocol=udp\nPort=/dev/ttyAMA0\nSpeed=1234\nModemPort=3334\nLocalPort=3335",
			mmdvmPortSettings{protocol: "udp", local: "127.0.0.1:3335", remote: "127.0.0.1:3334"}, ""},
		{"udp needs ModemPort", "Protocol=udp\nLocalPort=3335", mmdvmPortSettings{}, "ModemPort value is ''"},
		{"udp needs LocalPort", "Protocol=udp\nModemPort=3334", mmdvmPortSettings{}, "LocalPort value is ''"},
		{"udp port range", "Protocol=udp\nModemPort=70000\nLocalPort=3335", mmdvmPortSettings{}, "ModemPort value is '70000'"},
		{"other protocol", "Protocol=i2c\nPort=/dev/i2c-1", mmdvmPortSettings{}, "must be 'uart' or 'udp'"},
		{"no protocol", "Port=/dev/ttyAMA0\nSpeed=115200", mmdvmPortSettings{}, "must be 'uart' or 'udp'"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, err := ini.Load([]byte("[Modem]\n" + tt.cfg))
			if err != nil {
				t.Fatal(err)
			}
			got, err := mmdvmPortConfig(f.Section("Modem"))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want one containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestMMDVMPortName(t *testing.T) {
	if got := (mmdvmPortSettings{protocol: "uart", port: "/dev/ttyAMA0"}).name(); got != "/dev/ttyAMA0" {
		t.Errorf("uart name = %q", got)
	}
	if got := (mmdvmPortSettings{protocol: "udp", remote: "127.0.0.1:3334"}).name(); got != "udp 127.0.0.1:3334" {
		t.Errorf("udp name = %q", got)
	}
}

// udpResponder is a fake MMDVM-IQ: it answers the driver's handshake and
// status polls over UDP, from a fixed address, until stopped.
type udpResponder struct {
	conn *net.UDPConn
	done chan struct{}
	mu   sync.Mutex
	seen []byte // command types received
}

func startUDPResponder(t *testing.T, addr string) *udpResponder {
	t.Helper()
	a, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatal(err)
	}
	var c *net.UDPConn
	for i := 0; i < 50; i++ { // the port may still be in use for a moment after a restart
		if c, err = net.ListenUDP("udp", a); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	r := &udpResponder{conn: c, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		b := make([]byte, 2048)
		for {
			n, from, err := c.ReadFromUDP(b)
			if err != nil {
				return
			}
			if n < 3 || b[0] != mmdvmFrameStart {
				continue
			}
			r.mu.Lock()
			r.seen = append(r.seen, b[2])
			r.mu.Unlock()
			var reply []byte
			switch b[2] {
			case mmdvmGetVersion:
				reply = modemMsg(mmdvmGetVersion, append([]byte{1}, "MMDVM-IQ 20261230 (fake)"...))
			case mmdvmSetFrequency:
				// As MMDVM-IQ and the MMDVM repeater firmware: NAK
				// (reason 4) without the POCSAG frequency.
				if n < 17 {
					reply = modemMsg(mmdvmNAK, []byte{b[2], 4})
				} else {
					reply = modemMsg(mmdvmACK, []byte{b[2]})
				}
			case mmdvmGetStatus:
				reply = modemMsg(mmdvmGetStatus, []byte{0x40, 0, 0, 0, 0, 0, 0, 0, 10})
			default:
				reply = modemMsg(mmdvmACK, []byte{b[2]})
			}
			c.WriteToUDP(reply, from)
		}
	}()
	return r
}

func (r *udpResponder) stop() {
	r.conn.Close()
	<-r.done
}

func (r *udpResponder) saw(typ byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return bytes.IndexByte(r.seen, typ) >= 0
}

// TestMMDVMOverUDP: the driver sets up a UDP modem (version, frequency,
// config, mode), and when the modem stops answering, reports it lost and
// sets it up again once it is back at the same address, without a restart
// of the driver.
func TestMMDVMOverUDP(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a few seconds (readVersion waits 2 s before it asks)")
	}
	modemAddr, localAddr := freeLocal(t), freeLocal(t)
	r := startUDPResponder(t, modemAddr)

	m := &MMDVM{sendCmds: make(chan []byte, 10), portName: "udp " + modemAddr,
		rxFrequency: 433_800_000, txFrequency: 433_500_000, config: MMDVMConfig{m17Enabled: true}}
	m.sleep = func(time.Duration) {} // reconnect at once
	m.openPort = func() (io.ReadWriteCloser, error) {
		return openUDPModemPort(localAddr, modemAddr, 20*time.Millisecond, 300*time.Millisecond)
	}
	if err := m.open(); err != nil {
		t.Fatalf("open over UDP: %v", err)
	}
	// SetMode isn't acknowledged, so give the fake a moment to read it.
	deadline := time.Now().Add(2 * time.Second)
	for !r.saw(mmdvmSetMode) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	for _, typ := range []byte{mmdvmGetVersion, mmdvmSetFrequency, mmdvmSetConfig, mmdvmSetMode} {
		if !r.saw(typ) {
			t.Errorf("the modem never got command %02x", typ)
		}
	}
	if got := m.Ident(); !strings.Contains(got, "MMDVM-IQ") {
		t.Errorf("Ident = %q", got)
	}

	done := make(chan struct{})
	go func() { m.modemReceive(); close(done) }()
	defer func() {
		m.Close()
		waitReceive(t, done, 5*time.Second)
	}()

	// MMDVM-IQ stops: the driver notices from the silence.
	r.stop()
	deadline = time.Now().Add(5 * time.Second)
	for !m.isGone() {
		if time.Now().After(deadline) {
			t.Fatal("the driver did not notice the silent modem")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// MMDVM-IQ is back: the driver sets it up again.
	r2 := startUDPResponder(t, modemAddr)
	defer r2.stop()
	deadline = time.Now().Add(15 * time.Second)
	for m.isGone() || !r2.saw(mmdvmSetMode) {
		if time.Now().After(deadline) {
			t.Fatal("the driver did not set the restarted modem up again")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
