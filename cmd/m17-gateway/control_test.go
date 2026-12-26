package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/ini.v1"
)

// startTestControl starts the control service of a controlGateway on a
// socket in a temporary directory.
func startTestControl(t *testing.T) (*Gateway, string, *http.Client) {
	t.Helper()
	g, _, _ := controlGateway(t)
	// Unix socket paths are short (108 bytes): t.TempDir() can be too long
	dir, err := os.MkdirTemp("", "m17ctl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "c.sock")
	cs, err := startControl(g, controlConfig{enable: true, socket: sock, mode: 0o600})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cs.Close)
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	}}}
	return g, sock, client
}

func call(t *testing.T, c *http.Client, method, path, body string) (int, map[string]any) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, "http://m17-gateway"+path, r)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var v map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		t.Fatalf("%s %s: answer isn't JSON: %v", method, path, err)
	}
	return resp.StatusCode, v
}

func errCode(v map[string]any) string {
	e, _ := v["error"].(map[string]any)
	s, _ := e["code"].(string)
	return s
}

// TestControlService: status, lookup, link, wait and unlink over the socket.
func TestControlService(t *testing.T) {
	g, sock, c := startTestControl(t)

	if fi, err := os.Stat(sock); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("socket %v %v, want mode 0600", fi, err)
	}
	code, v := call(t, c, "GET", "/v1/status", "")
	if code != 200 || v["state"] != "linked" || v["reflector"] != "M17-AAA" || v["module"] != "C" || v["callsign"] != "N1ADJ G" {
		t.Errorf("status %d %v", code, v)
	}
	code, v = call(t, c, "GET", "/v1/reflectors?q=bbb", "")
	if l, _ := v["reflectors"].([]any); code != 200 || len(l) != 1 || l[0].(map[string]any)["name"] != "M17-BBB" {
		t.Errorf("reflectors %d %v", code, v)
	}

	code, v = call(t, c, "PUT", "/v1/link", `{"reflector":"m17-bbb","module":"d"}`)
	if code != 202 {
		t.Fatalf("link %d %v", code, v)
	}
	code, v = call(t, c, "GET", "/v1/link?wait=5s", "")
	st, _ := v["status"].(map[string]any)
	if code != 200 || v["settled"] != true || st["state"] != "linked" || st["reflector"] != "M17-BBB" || st["module"] != "D" {
		t.Errorf("wait %d %v", code, v)
	}

	code, v = call(t, c, "DELETE", "/v1/link", "")
	if code != 202 {
		t.Fatalf("unlink %d %v", code, v)
	}
	waitLink(t, g, "unlinked", "", "")
}

// TestControlServiceRefusals: bad requests change nothing and say why.
func TestControlServiceRefusals(t *testing.T) {
	g, _, c := startTestControl(t)
	for _, tc := range []struct {
		method, path, body string
		status             int
		code               string
	}{
		{"PUT", "/v1/link", `{"reflector":"M17-ZZZ","module":"C"}`, 404, "unknown_reflector"},
		{"PUT", "/v1/link", `{"reflector":"M17-BBB","module":"1"}`, 400, "bad_reflector"},
		{"PUT", "/v1/link", `{"reflector":""}`, 400, "bad_request"},
		{"PUT", "/v1/link", `{"reflector":"M17-BBB","when":"later"}`, 400, "bad_request"},
		{"PUT", "/v1/link", `{"reflector":"M17-BBB","extra":1}`, 400, "bad_request"},
		{"PUT", "/v1/link", `not json`, 400, "bad_request"},
		{"PUT", "/v1/link", `{"reflector":"` + strings.Repeat("A", 5000) + `"}`, 400, "bad_request"},
		{"GET", "/v1/link?wait=soon", "", 400, "bad_request"},
		{"POST", "/v1/status", "", 405, "method_not_allowed"},
		{"GET", "/v2/status", "", 404, "not_found"},
	} {
		req, _ := http.NewRequest(tc.method, "http://m17-gateway"+tc.path, strings.NewReader(tc.body))
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var v map[string]any
		json.NewDecoder(resp.Body).Decode(&v)
		resp.Body.Close()
		if resp.StatusCode != tc.status || (tc.code != "" && errCode(v) != tc.code) {
			t.Errorf("%s %s %.40s: %d %v, want %d %s", tc.method, tc.path, tc.body, resp.StatusCode, v, tc.status, tc.code)
		}
	}
	time.Sleep(3 * linkPoll)
	if s := g.linkSnapshot(); s.Reflector != "M17-AAA" || s.Pending != nil || s.Last != nil {
		t.Errorf("after refusals: %+v", s)
	}
}

// TestCtl: the -ctl client against a running service.
func TestCtl(t *testing.T) {
	g, sock, _ := startTestControl(t)
	run := func(args ...string) (int, string) {
		var out, errOut bytes.Buffer
		code := runCtl(sock, false, args, &out, &errOut)
		return code, out.String() + errOut.String()
	}
	if code, out := run("status"); code != 0 || !strings.Contains(out, `"M17-AAA"`) {
		t.Errorf("status: %d %s", code, out)
	}
	if code, out := run("link", "M17-BBB", "C"); code != 0 || !strings.Contains(out, `"M17-BBB"`) {
		t.Errorf("link: %d %s", code, out)
	}
	if code, out := run("wait", "5s"); code != 0 || !strings.Contains(out, `"settled": true`) {
		t.Errorf("wait: %d %s", code, out)
	}
	waitLink(t, g, "linked", "M17-BBB", "C")
	if code, out := run("link", "M17-ZZZ", "C"); code != 1 || !strings.Contains(out, "unknown_reflector") {
		t.Errorf("unknown reflector: %d %s", code, out)
	}
	if code, _ := run("frobnicate"); code != 2 {
		t.Errorf("bad command: %d, want 2", code)
	}
	if code, out := runCtlTo(t, filepath.Join(t.TempDir(), "none.sock")); code != 1 || !strings.Contains(out, "can't reach") {
		t.Errorf("no service: %d %s", code, out)
	}
}

func runCtlTo(t *testing.T, sock string) (int, string) {
	t.Helper()
	var out bytes.Buffer
	code := runCtl(sock, false, []string{"status"}, &out, &out)
	return code, out.String()
}

// TestControlStaleSocket: a socket left behind is replaced; a file that
// isn't a socket, or a socket in use, is not.
func TestControlStaleSocket(t *testing.T) {
	dir, err := os.MkdirTemp("", "m17ctl")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "c.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	if err := removeStaleSocket(sock); err == nil {
		t.Error("removed a socket in use")
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	ln.Close()
	if err := removeStaleSocket(sock); err != nil {
		t.Errorf("stale socket: %v", err)
	}
	plain := filepath.Join(dir, "file")
	os.WriteFile(plain, nil, 0o600)
	if err := removeStaleSocket(plain); err == nil {
		t.Error("removed a plain file")
	}
}

// TestControlConfig: [Control] defaults and checks.
func TestControlConfig(t *testing.T) {
	load := func(s string) (controlConfig, error) {
		cfg, err := ini.Load([]byte(s))
		if err != nil {
			t.Fatal(err)
		}
		return parseControl(cfg, true)
	}
	c, err := load("")
	if err != nil || !c.enable || c.socket != defaultControlSocket || c.mode != 0o660 {
		t.Errorf("defaults %+v %v", c, err)
	}
	c, err = load("[Control]\nEnable=true\nSocket=/tmp/x.sock\nMode=0600\n")
	if err != nil || !c.enable || c.socket != "/tmp/x.sock" || c.mode != 0o600 {
		t.Errorf("set %+v %v", c, err)
	}
	for _, bad := range []string{
		"[Control]\nEnable=maybe\n",
		"[Control]\nSocket=relative.sock\n",
		"[Control]\nMode=999\n",
		"[Control]\nEnable=true\nGroup=no-such-group-m17\n",
	} {
		if _, err := load(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// TestControlOff: with the service off nothing listens.
func TestControlOff(t *testing.T) {
	cs, err := startControl(&Gateway{}, controlConfig{})
	if cs != nil || err != nil {
		t.Errorf("startControl when off: %v %v", cs, err)
	}
	cs.Close() // safe on nil
}
