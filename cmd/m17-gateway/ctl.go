package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"gopkg.in/ini.v1"
)

// -ctl: a small client of the control service, for shells and scripts.

// ctlSocket is the socket -ctl talks to: -socket, else [Control] Socket in
// the configuration file, else the default.
func ctlSocket(flagSocket, configFile string) string {
	if flagSocket != "" {
		return flagSocket
	}
	if cfg, err := ini.Load(configFile); err == nil {
		if s := cfg.Section("Control").Key("Socket").String(); s != "" {
			return s
		}
	}
	return defaultControlSocket
}

const ctlUsage = `usage: m17-gateway -ctl [-socket path] [-now] command
commands:
  status                    the link, and any change waiting to be made
  reflectors [filter]       the reflectors the gateway could link to
  link <reflector> [module] link, or relink, e.g. link M17-M17 C
  unlink                    drop the link (RF only)
  wait [duration]           wait for a change to be made (default 30s)
`

// runCtl sends one command and prints the answer. It returns the exit
// status: 0 done, 1 refused or failed, 2 usage.
func runCtl(socket string, now bool, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, ctlUsage)
		return 2
	}
	client := &http.Client{
		Timeout: maxWait + 10*time.Second,
		Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socket)
		}},
	}
	when := "idle"
	if now {
		when = "now"
	}
	var method, path string
	var body io.Reader
	switch cmd := strings.ToLower(args[0]); {
	case cmd == "status" && len(args) == 1:
		method, path = http.MethodGet, "/v1/status"
	case cmd == "reflectors" && len(args) <= 2:
		method, path = http.MethodGet, "/v1/reflectors"
		if len(args) == 2 {
			path += "?q=" + url.QueryEscape(args[1])
		}
	case cmd == "link" && (len(args) == 2 || len(args) == 3):
		module := ""
		if len(args) == 3 {
			module = args[2]
		}
		b, _ := json.Marshal(map[string]string{"reflector": args[1], "module": module, "when": when})
		method, path, body = http.MethodPut, "/v1/link", strings.NewReader(string(b))
	case cmd == "unlink" && len(args) == 1:
		method, path = http.MethodDelete, "/v1/link?when="+when
	case cmd == "wait" && len(args) <= 2:
		d := "30s"
		if len(args) == 2 {
			d = args[1]
		}
		method, path = http.MethodGet, "/v1/link?wait="+url.QueryEscape(d)
	default:
		fmt.Fprint(stderr, ctlUsage)
		return 2
	}
	req, err := http.NewRequest(method, "http://m17-gateway"+path, body)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintf(stderr, "can't reach the gateway's control service at %s: %v\n(is [Control] Enable on, and may this user use the socket?)\n", socket, err)
		return 1
	}
	defer resp.Body.Close()
	io.Copy(stdout, resp.Body)
	if resp.StatusCode >= 300 {
		return 1
	}
	return 0
}
