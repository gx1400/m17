package modem

import (
	"bytes"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jancona/m17"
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
// reads return no data. Writes back to back, with no read between them to
// take the ICMP error, must not fail either, and are counted as not sent.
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
	cmd := []byte{mmdvmFrameStart, 3, mmdvmGetStatus}
	for i := 0; i < 5; i++ {
		n, err := p.Write(cmd)
		if n != len(cmd) || err != nil {
			t.Fatalf("back-to-back write %d = %d, %v; want %d, nil", i, n, err, len(cmd))
		}
		time.Sleep(5 * time.Millisecond) // for the ICMP error to come back
	}
	if p.droppedCount() == 0 {
		t.Error("no datagram counted as not sent, though nothing was listening")
	}
}

// TestUDPPortHeardKeepsItUp: a modem that keeps answering is never taken
// for a silent one, however long it runs: each datagram restarts the
// silence limit, not only the first.
func TestUDPPortHeardKeepsItUp(t *testing.T) {
	f := newFakeUDPModem(t)
	p := openTestUDPPort(t, f, time.Second)
	clock := time.Now()
	p.now = func() time.Time { return clock }

	for i := 0; i < 10; i++ { // 5 silence limits in all
		f.send([]byte{0xE0, 3, mmdvmGetStatus})
		if got := readAll(t, p, 3); len(got) != 3 {
			t.Fatalf("step %d: got % x", i, got)
		}
		clock = clock.Add(500 * time.Millisecond)
		if n, err := p.Read(make([]byte, 1)); n != 0 || err != nil {
			t.Fatalf("step %d, %v after the last datagram: read = %d, %v; want 0, nil", i, 500*time.Millisecond, n, err)
		}
	}
	clock = clock.Add(time.Second)
	if _, err := p.Read(make([]byte, 1)); !errors.Is(err, errMMDVMUDPSilent) {
		t.Fatalf("after the limit with nothing heard: err = %v, want errMMDVMUDPSilent", err)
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
		{"udp remote modem binds every address", "Protocol=udp\nModemAddress=192.168.1.20\nModemPort=3334\nLocalPort=3335",
			mmdvmPortSettings{protocol: "udp", local: ":3335", remote: "192.168.1.20:3334"}, ""},
		{"udp remote modem by name binds every address", "Protocol=udp\nModemAddress=sdr.example\nModemPort=3334\nLocalPort=3335",
			mmdvmPortSettings{protocol: "udp", local: ":3335", remote: "sdr.example:3334"}, ""},
		{"udp localhost stays on loopback", "Protocol=udp\nModemAddress=localhost\nModemPort=3334\nLocalPort=3335",
			mmdvmPortSettings{protocol: "udp", local: "127.0.0.1:3335", remote: "localhost:3334"}, ""},
		{"udp IPv6 loopback", "Protocol=udp\nModemAddress=::1\nModemPort=3334\nLocalAddress=::1\nLocalPort=3335",
			mmdvmPortSettings{protocol: "udp", local: "[::1]:3335", remote: "[::1]:3334"}, ""},
		{"udp loopback LocalAddress, remote modem", "Protocol=udp\nModemAddress=192.168.1.20\nModemPort=3334\nLocalAddress=127.0.0.1\nLocalPort=3335",
			mmdvmPortSettings{}, "LocalAddress 127.0.0.1 is a loopback address, which can't reach ModemAddress 192.168.1.20"},
		{"udp same port on loopback", "Protocol=udp\nModemPort=3334\nLocalPort=3334",
			mmdvmPortSettings{}, "ModemPort and LocalPort are both 3334 on the same host"},
		{"udp same port, same address", "Protocol=udp\nModemAddress=192.168.1.20\nModemPort=3334\nLocalAddress=192.168.1.20\nLocalPort=3334",
			mmdvmPortSettings{}, "both 3334 on the same host"},
		{"udp same port, every address, loopback modem", "Protocol=udp\nModemPort=3334\nLocalAddress=0.0.0.0\nLocalPort=3334",
			mmdvmPortSettings{}, "both 3334 on the same host"},
		{"udp same port on two hosts", "Protocol=udp\nModemAddress=192.168.1.20\nModemPort=3334\nLocalPort=3334",
			mmdvmPortSettings{protocol: "udp", local: ":3334", remote: "192.168.1.20:3334"}, ""},
		{"udp ignores Port and Speed", "Protocol=udp\nPort=/dev/ttyAMA0\nSpeed=1234\nModemPort=3334\nLocalPort=3335",
			mmdvmPortSettings{protocol: "udp", local: "127.0.0.1:3335", remote: "127.0.0.1:3334"}, ""},
		{"udp needs ModemPort", "Protocol=udp\nLocalPort=3335", mmdvmPortSettings{}, "ModemPort value is ''"},
		{"udp needs LocalPort", "Protocol=udp\nModemPort=3334", mmdvmPortSettings{}, "LocalPort value is ''"},
		{"udp port range", "Protocol=udp\nModemPort=70000\nLocalPort=3335", mmdvmPortSettings{}, "ModemPort value is '70000'"},
		{"udp LocalPort range", "Protocol=udp\nModemPort=3334\nLocalPort=65536", mmdvmPortSettings{}, "LocalPort value is '65536'"},
		{"udp port 0", "Protocol=udp\nModemPort=0\nLocalPort=3335", mmdvmPortSettings{}, "ModemPort value is '0'"},
		{"udp port not a number", "Protocol=udp\nModemPort=3334\nLocalPort=mmdvm", mmdvmPortSettings{}, "LocalPort value is 'mmdvm'"},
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

// mmdvmIQIdent is a description as MMDVM-IQ builds it (HW_TYPE, VERSION,
// GITVERSION), here for gx1400/MMDVM-IQ branch m17 at 57d7f66.
const mmdvmIQIdent = "MMDVM-IQ 20261230 GitID #57d7f66"

// mmdvmIQFake is a fake MMDVM-IQ on UDP. It answers as MMDVM-IQ's
// SerialPort.cpp does (gx1400/MMDVM-IQ branch m17): protocol 2, no UDID, a
// 17-byte status with the M17 TX space at payload index 9, and NAKs (reason
// 4) for a SetConfig or SetFrequency that is too short. It replies from a
// fixed address to wherever the driver sends from.
type mmdvmIQFake struct {
	conn  *net.UDPConn
	done  chan struct{}
	noM17 bool // as stock g4klx/MMDVM-IQ: no M17 capability, SetMode M17 NAKed

	mu        sync.Mutex
	seen      []byte // command types received
	configLen int    // payload length of the last SetConfig
	m17       []byte // M17 frame types received, in order
	peer      *net.UDPAddr
}

func startMMDVMIQFake(t *testing.T, addr string, noM17 bool) *mmdvmIQFake {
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
	f := &mmdvmIQFake{conn: c, done: make(chan struct{}), noM17: noM17}
	go f.serve()
	return f
}

func (f *mmdvmIQFake) serve() {
	defer close(f.done)
	b := make([]byte, 2048)
	for {
		n, from, err := f.conn.ReadFromUDP(b)
		if err != nil {
			return
		}
		if n < 3 || b[0] != mmdvmFrameStart {
			continue
		}
		typ, payload := b[2], b[3:n]
		f.mu.Lock()
		f.peer = from
		f.seen = append(f.seen, typ)
		var reply []byte
		nak := func(reason byte) []byte { return modemMsg(mmdvmNAK, []byte{typ, reason}) }
		ack := modemMsg(mmdvmACK, []byte{typ})
		switch typ {
		case mmdvmGetVersion:
			caps1 := byte(mmdvmCapabilities1DSTAR | mmdvmCapabilities1DMR | mmdvmCapabilities1YSF |
				mmdvmCapabilities1P25 | mmdvmCapabilities1NXDN | mmdvmCapabilities1M17 | mmdvmCapabilities1FM)
			if f.noM17 {
				caps1 &^= mmdvmCapabilities1M17
			}
			// CPU type 99 (unknown), then the description: no UDID.
			reply = modemMsg(mmdvmGetVersion, append([]byte{2, caps1, mmdvmCapabilities2POCSAG, 99}, mmdvmIQIdent...))
		case mmdvmGetStatus:
			status := make([]byte, 17)
			status[9] = 10 // M17 TX space
			reply = modemMsg(mmdvmGetStatus, status)
		case mmdvmSetConfig:
			f.configLen = len(payload)
			if len(payload) < 37 {
				reply = nak(4)
			} else {
				reply = ack
			}
		case mmdvmSetFrequency:
			if len(payload) < 14 {
				reply = nak(4)
			} else {
				reply = ack
			}
		case mmdvmSetMode:
			if len(payload) < 1 || payload[0] == mmdvmModeM17 && f.noM17 {
				reply = nak(4)
			} else {
				reply = ack
			}
		case mmdvmM17LinkSetup, mmdvmM17Stream, mmdvmM17Packet, mmdvmM17EOT:
			// Taken without a reply, as MMDVM-IQ does when it has room.
			f.m17 = append(f.m17, typ)
		default:
			reply = nak(1)
		}
		f.mu.Unlock()
		if reply != nil {
			f.conn.WriteToUDP(reply, from)
		}
	}
}

func (f *mmdvmIQFake) stop() {
	f.conn.Close()
	<-f.done
}

func (f *mmdvmIQFake) saw(typ byte) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return bytes.IndexByte(f.seen, typ) >= 0
}

// m17Frames returns the M17 frame types received so far as a string: P
// preamble, L LSF, s stream, p packet, E EOT.
func (f *mmdvmIQFake) m17Frames() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var s string
	for _, typ := range f.m17 {
		s += map[byte]string{mmdvmM17LinkSetup: "L", mmdvmM17Stream: "s", mmdvmM17Packet: "p", mmdvmM17EOT: "E"}[typ]
	}
	return s
}

// sendRX sends M17 frames to the driver as MMDVM-IQ's M17RX does: a
// control byte, the 48-byte frame with its sync word, and two RSSI bytes;
// an EOT has no payload.
func (f *mmdvmIQFake) sendRX(t *testing.T, typ byte, data []byte) {
	t.Helper()
	f.mu.Lock()
	peer := f.peer
	f.mu.Unlock()
	var payload []byte
	if typ != mmdvmM17EOT {
		syncWord := map[byte][]byte{mmdvmM17LinkSetup: m17.LSFSyncBytes, mmdvmM17Stream: m17.StreamSyncBytes}[typ]
		payload = append(append(append([]byte{0x01}, syncWord...), data...), 0x00, 0x40)
	}
	if _, err := f.conn.WriteToUDP(modemMsg(typ, payload), peer); err != nil {
		t.Fatal(err)
	}
}

type sinkFrame struct {
	typ  uint16
	bits []m17.SoftBit
}

// checkRXOverUDP has the fake send an LSF, a stream frame and an EOT, and
// checks that the driver hands them to its frame sink.
func checkRXOverUDP(t *testing.T, f *mmdvmIQFake, frames chan sinkFrame) {
	t.Helper()
	data := bytes.Repeat([]byte{0xA5, 0x3C}, 23) // 46 bytes after the sync word
	f.sendRX(t, mmdvmM17LinkSetup, data)
	f.sendRX(t, mmdvmM17Stream, data)
	f.sendRX(t, mmdvmM17EOT, nil)
	for _, want := range []uint16{m17.LSFSync, m17.StreamSync, m17.EOTMarker} {
		select {
		case got := <-frames:
			if got.typ != want {
				t.Fatalf("frame sink got type %04x, want %04x", got.typ, want)
			}
			if want != m17.EOTMarker && !slices.Equal(got.bits, bytesToSoftBits(data)) {
				t.Fatalf("frame %04x: soft bits differ from what the modem sent", want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("frame sink never got type %04x", want)
		}
	}
}

// checkTXOverUDP sends a one-frame voice stream and checks that the fake
// gets preamble, LSF, the frame and an EOT, which needs the TX space from
// the protocol 2 status reply.
func checkTXOverUDP(t *testing.T, m *MMDVM, f *mmdvmIQFake, streamID uint16) {
	t.Helper()
	before := f.m17Frames()
	lsf, err := m17.NewLSF("@ALL", "N0CALL", m17.LSFTypeStream, m17.LSFDataTypeVoice, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.TransmitVoiceStream(m17.NewStreamDatagram(streamID, 0|0x8000, &lsf, make([]byte, 16))); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for strings.TrimPrefix(f.m17Frames(), before) != "LLsE" {
		if time.Now().After(deadline) {
			t.Fatalf("the modem got M17 frames %q, want LLsE (preamble, LSF, stream, EOT)", strings.TrimPrefix(f.m17Frames(), before))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitFor polls cond until it holds or the time is up.
func waitFor(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestMMDVMOverUDP: the driver sets a protocol 2 UDP modem up (version,
// frequency, protocol 2 config, mode), keeps it while it answers for longer
// than the silence limit, receives and transmits M17 over it, and when the
// modem stops answering, reports it lost and sets it up again once it is back
// at the same address, without a restart of the driver.
func TestMMDVMOverUDP(t *testing.T) {
	if testing.Short() {
		t.Skip("takes several seconds (readVersion waits 2 s before it asks)")
	}
	const silence = time.Second
	modemAddr, localAddr := freeLocal(t), freeLocal(t)
	f := startMMDVMIQFake(t, modemAddr, false)

	frames := make(chan sinkFrame, 10)
	m := &MMDVM{sendCmds: make(chan []byte, 10), portName: "udp " + modemAddr, sleep: time.Sleep,
		rxFrequency: 433_800_000, txFrequency: 433_500_000, config: MMDVMConfig{m17Enabled: true}}
	m.openPort = func() (io.ReadWriteCloser, error) {
		return openUDPModemPort(localAddr, modemAddr, 20*time.Millisecond, silence)
	}
	m.StartDecoding(func(typ uint16, bits []m17.SoftBit) { frames <- sinkFrame{typ, bits} })
	if err := m.open(); err != nil {
		t.Fatalf("open over UDP: %v", err)
	}
	for _, typ := range []byte{mmdvmGetVersion, mmdvmSetFrequency, mmdvmSetConfig, mmdvmSetMode} {
		if !f.saw(typ) {
			t.Errorf("the modem never got command %02x", typ)
		}
	}
	if got := m.Ident(); got != mmdvmIQIdent {
		t.Errorf("Ident = %q, want %q", got, mmdvmIQIdent)
	}
	if m.ProtocolVersion() != 2 {
		t.Errorf("protocol %d, want 2", m.ProtocolVersion())
	}

	done := make(chan struct{})
	go func() { m.modemReceive(); close(done) }()
	go m.modemSend()
	defer func() {
		m.Close()
		waitReceive(t, done, 5*time.Second)
	}()

	// A modem that answers stays up past the silence limit.
	waitFor(t, 2*time.Second, "no TX space from the protocol 2 status", func() bool { return m.getSpace() > 1 })
	time.Sleep(silence + silence/2)
	if m.isGone() {
		t.Fatal("the driver dropped a modem that kept answering")
	}
	checkRXOverUDP(t, f, frames)
	checkTXOverUDP(t, m, f, 0x1234)

	// MMDVM-IQ stops: the driver notices from the silence.
	f.stop()
	waitFor(t, 5*time.Second, "the driver did not notice the silent modem", m.isGone)

	// MMDVM-IQ is back: the driver sets it up again, and M17 goes both ways.
	f2 := startMMDVMIQFake(t, modemAddr, false)
	defer f2.stop()
	waitFor(t, 15*time.Second, "the driver did not set the restarted modem up again",
		func() bool { return !m.isGone() && f2.saw(mmdvmSetMode) })
	waitFor(t, 2*time.Second, "no TX space after the reconnect", func() bool { return m.getSpace() > 1 })
	checkRXOverUDP(t, f2, frames)
	checkTXOverUDP(t, m, f2, 0x5678)
}

// TestNewMMDVMOverUDP: NewMMDVM with Protocol=udp in the [Modem] section
// reaches the modem over UDP and sets it up as protocol 2.
func TestNewMMDVMOverUDP(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a few seconds (readVersion waits 2 s before it asks)")
	}
	modemAddr, localAddr := freeLocal(t), freeLocal(t)
	_, modemPort, _ := net.SplitHostPort(modemAddr)
	_, localPort, _ := net.SplitHostPort(localAddr)
	f := startMMDVMIQFake(t, modemAddr, false)
	defer f.stop()
	cfg, err := ini.Load([]byte("[Modem]\nProtocol=udp\nModemPort=" + modemPort + "\nLocalPort=" + localPort + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewMMDVM(433_800_000, 433_500_000, 0, false, cfg.Section("Modem"), true)
	if err != nil {
		t.Fatalf("NewMMDVM: %v", err)
	}
	defer m.Close()
	if got := m.Ident(); got != mmdvmIQIdent {
		t.Errorf("Ident = %q, want %q", got, mmdvmIQIdent)
	}
	if m.PortName() != "udp "+modemAddr {
		t.Errorf("PortName = %q", m.PortName())
	}
	f.mu.Lock()
	configLen := f.configLen
	f.mu.Unlock()
	if configLen < 37 {
		t.Errorf("SetConfig payload %d bytes, want the protocol 2 config (37 or more)", configLen)
	}
	waitFor(t, 2*time.Second, "no TX space from the protocol 2 status", func() bool { return m.getSpace() > 1 })
	checkTXOverUDP(t, m, f, 0x4242)
}

// TestMMDVMOverUDPWithoutM17: stock MMDVM-IQ (g4klx master) has no M17
// mode; the driver refuses it at once instead of running deaf.
func TestMMDVMOverUDPWithoutM17(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a few seconds (readVersion waits 2 s before it asks)")
	}
	modemAddr, localAddr := freeLocal(t), freeLocal(t)
	f := startMMDVMIQFake(t, modemAddr, true)
	defer f.stop()
	m := &MMDVM{sendCmds: make(chan []byte, 10), portName: "udp " + modemAddr, config: MMDVMConfig{m17Enabled: true}}
	m.openPort = func() (io.ReadWriteCloser, error) {
		return openUDPModemPort(localAddr, modemAddr, 20*time.Millisecond, time.Minute)
	}
	err := m.open()
	m.getPort().Close()
	if !errors.Is(err, ErrModemNoM17) {
		t.Fatalf("open: %v, want ErrModemNoM17", err)
	}
	if !strings.Contains(err.Error(), mmdvmIQIdent) {
		t.Errorf("error doesn't name the modem: %v", err)
	}
	if f.saw(mmdvmSetMode) {
		t.Error("SetMode sent to a modem without M17")
	}
}
