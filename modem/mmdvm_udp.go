package modem

import (
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"syscall"
	"time"
)

// An MMDVM modem reached over UDP rather than a serial port, as MMDVMHost's
// Protocol=udp does: MMDVM-IQ (the MMDVM firmware run as a program, for SDRs
// such as the SX1255 HAT) and other UDP modems. The bytes are the same MMDVM
// serial protocol; each datagram carries part of the byte stream.

// mmdvmUDPDatagramLen is the largest datagram read. MMDVM frames are at most
// 255 bytes, and MMDVM-IQ sends one frame per datagram, but a datagram may
// hold several frames.
const mmdvmUDPDatagramLen = 2048

// mmdvmUDPSilence is how long the modem may send nothing, once it has been
// heard, before the port reports it lost. modemReceive asks for the modem's
// status every 250 ms and the modem always answers, so this is about a dozen
// missed replies. UDP has no disconnect, so this is what tells the driver
// that MMDVM-IQ has stopped, and the usual reconnect takes over.
const mmdvmUDPSilence = 3 * time.Second

// errMMDVMUDPSilent is the read error for a modem that has stopped answering.
var errMMDVMUDPSilent = errors.New("the modem has sent nothing")

// udpModemPort is an io.ReadWriteCloser over a connected UDP socket, with the
// read semantics of the serial port: Read hands out the stream a byte range
// at a time and returns (0, nil) when nothing arrives within readTimeout.
//
// It reads whole datagrams and queues them, because the driver reads one byte
// at a time, and a short read of a UDP datagram discards the rest of it.
// The socket is connected to the modem's address, so the kernel drops
// datagrams from anyone else.
type udpModemPort struct {
	conn        *net.UDPConn
	remote      string
	readTimeout time.Duration
	silence     time.Duration
	now         func() time.Time

	// Only the driver's receive goroutine reads, but Close may run on
	// another goroutine.
	mu        sync.Mutex
	pending   []byte
	datagram  []byte
	heard     bool
	lastHeard time.Time
}

// openUDPModemPort binds local and sends to and receives from remote, both
// host:port.
func openUDPModemPort(local, remote string, readTimeout, silence time.Duration) (*udpModemPort, error) {
	laddr, err := net.ResolveUDPAddr("udp", local)
	if err != nil {
		return nil, fmt.Errorf("modem LocalAddress/LocalPort %s: %w", local, err)
	}
	raddr, err := net.ResolveUDPAddr("udp", remote)
	if err != nil {
		return nil, fmt.Errorf("modem ModemAddress/ModemPort %s: %w", remote, err)
	}
	conn, err := net.DialUDP("udp", laddr, raddr)
	if err != nil {
		return nil, err
	}
	return &udpModemPort{
		conn:        conn,
		remote:      remote,
		readTimeout: readTimeout,
		silence:     silence,
		now:         time.Now,
		datagram:    make([]byte, mmdvmUDPDatagramLen),
	}, nil
}

// refused is the error a connected UDP socket reports after the modem's
// host answered with ICMP port unreachable: nothing is listening yet, or any
// more. It means no data, not a broken port; the silence rule decides.
func refused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

func (p *udpModemPort) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	p.mu.Lock()
	if len(p.pending) > 0 {
		n := copy(b, p.pending)
		p.pending = p.pending[n:]
		p.mu.Unlock()
		return n, nil
	}
	p.mu.Unlock()

	if err := p.conn.SetReadDeadline(p.now().Add(p.readTimeout)); err != nil {
		return 0, err
	}
	n, err := p.conn.Read(p.datagram)
	switch {
	case err == nil && n > 0:
		p.mu.Lock()
		p.heard = true
		p.lastHeard = p.now()
		p.pending = append(p.pending[:0], p.datagram[:n]...)
		c := copy(b, p.pending)
		p.pending = p.pending[c:]
		p.mu.Unlock()
		return c, nil
	case err == nil, errors.Is(err, os.ErrDeadlineExceeded), refused(err):
		p.mu.Lock()
		silent := p.heard && p.now().Sub(p.lastHeard) > p.silence
		p.mu.Unlock()
		if silent {
			return 0, fmt.Errorf("udp %s: %w for %v", p.remote, errMMDVMUDPSilent, p.silence)
		}
		return 0, nil
	default:
		return 0, err
	}
}

// Write sends b as one datagram. A refusal (nothing listening at the modem's
// address) is not an error: UDP is fire and forget, and the driver notices a
// missing modem from its silence.
func (p *udpModemPort) Write(b []byte) (int, error) {
	n, err := p.conn.Write(b)
	if err != nil && refused(err) {
		return len(b), nil
	}
	return n, err
}

func (p *udpModemPort) Close() error {
	return p.conn.Close()
}
