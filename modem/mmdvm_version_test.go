package modem

import (
	"errors"
	"io"
	"strings"
	"testing"
)

func TestMMDVMHWTypeFromDescription(t *testing.T) {
	for _, c := range []struct {
		description string
		want        byte
	}{
		{"MMDVM 20200308 TCXO (D-Star/DMR/System Fusion/P25/NXDN/M17/POCSAG/FM/AX.25)", mmdvmHWTypeMMDVM},
		{"DVMEGA HR3.26", mmdvmHWTypeDVMEGA},
		{"MMDVM_HS_Hat-v1.6.1 20230522 14.7456MHz ADF7021", mmdvmHWTypeMMDVM_HS_HAT},
		{"MMDVM_HS_Dual_Hat-v1.6.1 20251011 14.7456MHz dual ADF7021", mmdvmHWTypeMMDVM_HS_DUAL_HAT},
		{"MMDVM_HS-ADF7021 v1.6.1", mmdvmHWTypeMMDVM_HS},
		{"SkyBridge-v1.6.1", mmdvmHWTypeSKYBRIDGE},
		{"Something else", mmdvmHWTypeMMDVM},
		{"", mmdvmHWTypeMMDVM},
	} {
		if got := mmdvmHWTypeFromDescription([]byte(c.description)); got != c.want {
			t.Errorf("mmdvmHWTypeFromDescription(%q) = %d, want %d", c.description, got, c.want)
		}
	}
}

// TestReadVersionNULTerminated: the ident stops at the NUL that ends the
// description, as sent by MMDVM_HS_Dual_Hat firmware v1.6.1.
func TestReadVersionNULTerminated(t *testing.T) {
	p := &fakeModemPort{}
	description := "MMDVM_HS_Dual_Hat-v1.6.1 20251011 14.7456MHz dual ADF7021 FW by CA6JAU GitID #403e47c"
	p.onWrite = func(cmd []byte) {
		if cmd[2] == mmdvmGetVersion {
			p.queue(modemMsg(mmdvmGetVersion, append(append([]byte{1}, description...), "\x00"+"00620046460000024E543547"...)))
		}
	}
	m := &MMDVM{port: p, sendCmds: make(chan []byte, 10)}
	if err := m.readVersion(); err != nil {
		t.Fatalf("readVersion: %v", err)
	}
	if m.Ident() != description || m.hwType != mmdvmHWTypeMMDVM_HS_DUAL_HAT {
		t.Errorf("ident %q, hardware %d; want %q, MMDVM_HS_Dual_Hat", m.Ident(), m.hwType, description)
	}
}

// TestReadVersionShortReply: a GetVersion reply too short to hold what its
// protocol version promises is skipped, not read past its end.
func TestReadVersionShortReply(t *testing.T) {
	p := &fakeModemPort{}
	replies := [][]byte{
		{},
		{2, 0x01, 0x02},
		append(append([]byte{2, 0x01, 0x02, 2}, make([]byte, 16)...), "DVMEGA HR3.26"...),
	}
	p.onWrite = func(cmd []byte) {
		if cmd[2] == mmdvmGetVersion && len(replies) > 0 {
			p.queue(modemMsg(mmdvmGetVersion, replies[0]))
			replies = replies[1:]
		}
	}
	m := &MMDVM{port: p, sendCmds: make(chan []byte, 10)}
	if err := m.readVersion(); err != nil {
		t.Fatalf("readVersion: %v", err)
	}
	if m.protocolVersion != 2 || m.hwType != mmdvmHWTypeDVMEGA || m.Ident() != "DVMEGA HR3.26" {
		t.Errorf("protocol %d, hardware %d, ident %q; want 2, DVMEGA, \"DVMEGA HR3.26\"", m.protocolVersion, m.hwType, m.Ident())
	}
}

// TestReadVersionMMDVMIQ: MMDVM-IQ's protocol 2 reply has no UDID (CPU type
// 99), so the description follows the CPU byte; the whole hardware string is
// the ident, even when the reply is shorter than one with a UDID.
func TestReadVersionMMDVMIQ(t *testing.T) {
	for _, description := range []string{"MMDVM-IQ 20261230 GitID #57d7f66", "MMDVM-IQ"} {
		p := &fakeModemPort{}
		p.onWrite = func(cmd []byte) {
			if cmd[2] == mmdvmGetVersion {
				p.queue(modemMsg(mmdvmGetVersion, append([]byte{2, mmdvmCapabilities1M17, 0, 99}, description...)))
			}
		}
		m := &MMDVM{port: p, sendCmds: make(chan []byte, 10)}
		if err := m.readVersion(); err != nil {
			t.Fatalf("readVersion: %v", err)
		}
		if m.protocolVersion != 2 || m.Ident() != description || m.capabilities[0] != mmdvmCapabilities1M17 {
			t.Errorf("protocol %d, ident %q, modes %02x; want 2, %q, M17", m.protocolVersion, m.Ident(), m.capabilities[0], description)
		}
	}
}

// TestReadVersionUDID: the MMDVM firmware's protocol 2 reply keeps 16 bytes
// for the UDID after the CPU type, for every CPU it reports (STM32 fills 12).
func TestReadVersionUDID(t *testing.T) {
	const description = "MMDVM 20240113 TCXO (D-Star/DMR/System Fusion/P25/NXDN/POCSAG/FM/AX.25)"
	for _, cpu := range []byte{0, 1, 2} {
		udid := []byte("0123456789ABCDEF")
		if cpu == 2 {
			udid = append([]byte("0123456789AB"), 0, 0, 0, 0)
		}
		p := &fakeModemPort{}
		p.onWrite = func(cmd []byte) {
			if cmd[2] == mmdvmGetVersion {
				p.queue(modemMsg(mmdvmGetVersion, append(append([]byte{2, 0x7F, 0x03, cpu}, udid...), description...)))
			}
		}
		m := &MMDVM{port: p, sendCmds: make(chan []byte, 10)}
		if err := m.readVersion(); err != nil {
			t.Fatalf("CPU %d: readVersion: %v", cpu, err)
		}
		if m.Ident() != description || m.hwType != mmdvmHWTypeMMDVM {
			t.Errorf("CPU %d: ident %q, hardware %d; want %q, MMDVM", cpu, m.Ident(), m.hwType, description)
		}
	}
}

// openWithFake runs open() against a fake port whose replies reply sets;
// any command reply leaves out gets an ACK, GetVersion a protocol 1 reply.
func openWithFake(t *testing.T, reply func(p *fakeModemPort, cmd []byte) bool) (*MMDVM, *fakeModemPort, error) {
	t.Helper()
	p := &fakeModemPort{}
	p.answerHandshake()
	handshake := p.onWrite
	p.onWrite = func(cmd []byte) {
		if !reply(p, cmd) {
			handshake(cmd)
		}
	}
	m := &MMDVM{sendCmds: make(chan []byte, 10), portName: "fake",
		rxFrequency: 439_000_000, txFrequency: 434_000_000, config: MMDVMConfig{m17Enabled: true}}
	m.openPort = func() (io.ReadWriteCloser, error) { return p, nil }
	return m, p, m.open()
}

// TestOpenWithoutM17Capability: a protocol 2 modem that doesn't list M17
// (stock MMDVM-IQ) is refused before it is configured.
func TestOpenWithoutM17Capability(t *testing.T) {
	var sent []byte
	_, _, err := openWithFake(t, func(p *fakeModemPort, cmd []byte) bool {
		sent = append(sent, cmd[2])
		if cmd[2] == mmdvmGetVersion {
			p.queue(modemMsg(mmdvmGetVersion, append([]byte{2, mmdvmCapabilities1DMR | mmdvmCapabilities1YSF, 0, 99}, "MMDVM-IQ 20250601"...)))
			return true
		}
		return false
	})
	if !errors.Is(err, ErrModemNoM17) || !strings.Contains(err.Error(), "MMDVM-IQ 20250601") {
		t.Fatalf("open: %v, want ErrModemNoM17 naming the modem", err)
	}
	for _, typ := range sent {
		if typ == mmdvmSetConfig || typ == mmdvmSetMode {
			t.Errorf("command %02x sent to a modem without M17", typ)
		}
	}
}

// TestOpenSetModeNAK: protocol 1 firmware lists no modes, but NAKs SetMode
// for one it doesn't have; open() reports that.
func TestOpenSetModeNAK(t *testing.T) {
	_, _, err := openWithFake(t, func(p *fakeModemPort, cmd []byte) bool {
		if cmd[2] == mmdvmSetMode {
			p.queue(modemMsg(mmdvmNAK, []byte{mmdvmSetMode, 4}))
			return true
		}
		return false
	})
	if !errors.Is(err, ErrModemNoM17) || !errors.Is(err, ErrModemNAK) {
		t.Fatalf("open: %v, want ErrModemNoM17 and ErrModemNAK", err)
	}
}

// TestOpenSetModeNoReply: a modem that doesn't answer SetMode at all is
// still used, as before the reply was read.
func TestOpenSetModeNoReply(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the reply timeout")
	}
	_, _, err := openWithFake(t, func(p *fakeModemPort, cmd []byte) bool {
		return cmd[2] == mmdvmSetMode // no reply
	})
	if err != nil {
		t.Fatalf("open: %v, want success without a SetMode reply", err)
	}
}
