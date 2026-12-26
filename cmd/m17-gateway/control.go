package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/ini.v1"
)

// The control service: HTTP with JSON on a Unix domain socket, so that a
// local program (a dashboard, or `m17-gateway -ctl`) can change the link
// while the gateway runs. There is no TCP listener. Who may use it is up
// to the socket's owner, group and mode. See docs/m17-gateway-control.md.

// controlConfig is the [Control] section.
type controlConfig struct {
	enable bool
	socket string
	group  string // "" leaves the gateway's own group
	mode   os.FileMode
}

const defaultControlSocket = "/run/m17-gateway/control.sock"

// maxWait bounds GET /v1/link?wait=.
const maxWait = time.Minute

// parseControl reads the [Control] section. check: also check that Group
// exists.
func parseControl(cfg *ini.File, check bool) (controlConfig, error) {
	sec := cfg.Section("Control")
	c := controlConfig{socket: defaultControlSocket, mode: 0o660}
	var errs []error
	if k := sec.Key("Enable"); k.String() != "" {
		var err error
		if c.enable, err = k.Bool(); err != nil {
			errs = append(errs, keyErr("Control Enable", err))
		}
	}
	if s := sec.Key("Socket").String(); s != "" {
		c.socket = s
	}
	if !filepath.IsAbs(c.socket) {
		errs = append(errs, fmt.Errorf("configured Control Socket must be an absolute path, got %s", c.socket))
	}
	c.group = sec.Key("Group").String()
	if check && c.enable && c.group != "" {
		if _, err := user.LookupGroup(c.group); err != nil {
			errs = append(errs, fmt.Errorf("configured Control Group %s doesn't exist", c.group))
		}
	}
	if s := sec.Key("Mode").String(); s != "" {
		m, err := strconv.ParseUint(s, 8, 32)
		if err != nil || m > 0o777 {
			errs = append(errs, fmt.Errorf("configured Control Mode must be octal permissions such as 0660, got %s", s))
		} else {
			c.mode = os.FileMode(m)
		}
	}
	return c, errors.Join(errs...)
}

// controlServer is the running control service.
type controlServer struct {
	g    *Gateway
	path string
	ln   net.Listener
	srv  *http.Server
}

// startControl starts the control service, if it's on. nil, nil when off.
func startControl(g *Gateway, c controlConfig) (*controlServer, error) {
	if !c.enable {
		return nil, nil
	}
	if err := removeStaleSocket(c.socket); err != nil {
		return nil, err
	}
	// Made under a temporary name, given its group and mode, then renamed
	// into place, so that the socket is never reachable with the mode the
	// umask would give it.
	tmp := fmt.Sprintf("%s.%d.tmp", c.socket, os.Getpid())
	os.Remove(tmp)
	ln, err := net.Listen("unix", tmp)
	if err != nil {
		return nil, fmt.Errorf("control socket %s: %w", c.socket, err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false) // Close removes c.socket
	cs := &controlServer{g: g, path: c.socket, ln: ln}
	fail := func(err error) (*controlServer, error) {
		ln.Close()
		os.Remove(tmp)
		return nil, err
	}
	if c.group != "" {
		grp, err := user.LookupGroup(c.group)
		if err != nil {
			return fail(fmt.Errorf("control socket group %s: %w", c.group, err))
		}
		gid, _ := strconv.Atoi(grp.Gid)
		if err := os.Chown(tmp, -1, gid); err != nil {
			return fail(fmt.Errorf("control socket group %s: %w", c.group, err))
		}
	}
	if err := os.Chmod(tmp, c.mode); err != nil {
		return fail(fmt.Errorf("control socket mode: %w", err))
	}
	if err := os.Rename(tmp, c.socket); err != nil {
		return fail(fmt.Errorf("control socket %s: %w", c.socket, err))
	}
	cs.srv = &http.Server{
		Handler:           cs.handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		IdleTimeout:       time.Minute,
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			return context.WithValue(ctx, peerKey{}, peerOf(conn))
		},
		ErrorLog: log.New(logWriter{}, "", 0),
	}
	go func() {
		if err := cs.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[ERROR] Control service stopped: %v", err)
		}
	}()
	log.Printf("[INFO] Control service listening on %s", c.socket)
	return cs, nil
}

// removeStaleSocket removes a socket left by a gateway that didn't stop
// cleanly. It refuses to remove anything else, or a socket that is in use.
func removeStaleSocket(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("control socket %s: %w", path, err)
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("control socket %s exists and isn't a socket", path)
	}
	if conn, err := net.DialTimeout("unix", path, time.Second); err == nil {
		conn.Close()
		return fmt.Errorf("control socket %s is in use by another process", path)
	}
	return os.Remove(path)
}

// Close stops the service and removes its socket.
func (cs *controlServer) Close() {
	if cs == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cs.srv.Shutdown(ctx)
	os.Remove(cs.path)
}

// logWriter sends the HTTP server's own messages to the log at WARN.
type logWriter struct{}

func (logWriter) Write(p []byte) (int, error) {
	log.Printf("[WARN] Control service: %s", strings.TrimSpace(string(p)))
	return len(p), nil
}

type peerKey struct{}

func peer(r *http.Request) string {
	if p, ok := r.Context().Value(peerKey{}).(string); ok && p != "" {
		return p
	}
	return "unknown peer"
}

// apiError is an error answer.
type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]apiError{"error": {Code: code, Message: msg}})
}

// statusAnswer is GET /v1/status's answer.
type statusAnswer struct {
	Callsign string `json:"callsign"`
	linkState
}

// linkAnswer is the answer to a link change.
type linkAnswer struct {
	Request linkRequest  `json:"request"`
	Status  statusAnswer `json:"status"`
}

func (cs *controlServer) status() statusAnswer {
	return statusAnswer{Callsign: cs.g.callsign, linkState: cs.g.linkSnapshot()}
}

func (cs *controlServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, cs.status())
	})
	mux.HandleFunc("GET /v1/reflectors", cs.listReflectors)
	mux.HandleFunc("PUT /v1/link", cs.putLink)
	mux.HandleFunc("DELETE /v1/link", cs.deleteLink)
	mux.HandleFunc("GET /v1/link", cs.waitLink)
	allowed := map[string]string{"/v1/status": "GET", "/v1/reflectors": "GET", "/v1/link": "GET, PUT, DELETE"}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if methods, ok := allowed[r.URL.Path]; ok {
			w.Header().Set("Allow", methods)
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", r.URL.Path+" takes "+methods)
			return
		}
		writeError(w, http.StatusNotFound, "not_found", "no such request; see docs/m17-gateway-control.md")
	})
	return mux
}

func (cs *controlServer) listReflectors(w http.ResponseWriter, r *http.Request) {
	q := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("q")))
	list := cs.g.reflectors()
	if q != "" {
		kept := list[:0]
		for _, refl := range list {
			if strings.Contains(strings.ToUpper(refl.Name), q) {
				kept = append(kept, refl)
			}
		}
		list = kept
	}
	writeJSON(w, http.StatusOK, map[string]any{"reflectors": list})
}

// parseWhen reads "idle" (the default) or "now".
func parseWhen(s string) (now bool, ok bool) {
	switch s {
	case "", "idle":
		return false, true
	case "now":
		return true, true
	}
	return false, false
}

func (cs *controlServer) putLink(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Reflector string `json:"reflector"`
		Module    string `json:"module"`
		When      string `json:"when"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	err := dec.Decode(&body)
	if err == nil && dec.Decode(&struct{}{}) != io.EOF {
		err = errors.New("data after the JSON object")
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "the body must be one JSON object: {\"reflector\", \"module\", \"when\"}: "+err.Error())
		return
	}
	body.Reflector = strings.ToUpper(strings.TrimSpace(body.Reflector))
	body.Module = strings.ToUpper(strings.TrimSpace(body.Module))
	if body.Reflector == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "reflector is required; to unlink, use DELETE /v1/link")
		return
	}
	now, ok := parseWhen(body.When)
	if !ok {
		writeError(w, http.StatusBadRequest, "bad_request", "when must be \"idle\" or \"now\"")
		return
	}
	cs.request(w, r, body.Reflector, body.Module, now)
}

func (cs *controlServer) deleteLink(w http.ResponseWriter, r *http.Request) {
	now, ok := parseWhen(r.URL.Query().Get("when"))
	if !ok {
		writeError(w, http.StatusBadRequest, "bad_request", "when must be \"idle\" or \"now\"")
		return
	}
	cs.request(w, r, "", "", now)
}

func (cs *controlServer) request(w http.ResponseWriter, r *http.Request, name, module string, now bool) {
	what := "unlink"
	if name != "" {
		what = "link to " + reflectorName(name, moduleByte(module))
	}
	when := "when idle"
	if now {
		when = "now"
	}
	req, err := cs.g.requestLink(name, module, now, reasonRemote)
	switch {
	case errors.Is(err, errUnknownReflector):
		log.Printf("[INFO] Control: refused %s from %s: not in the host files", what, peer(r))
		writeError(w, http.StatusNotFound, "unknown_reflector", fmt.Sprintf("%s isn't in the host files", name))
		return
	case errors.Is(err, errBadReflector):
		log.Printf("[INFO] Control: refused %s from %s: bad name or module", what, peer(r))
		writeError(w, http.StatusBadRequest, "bad_reflector", fmt.Sprintf("%q module %q isn't a valid reflector name and module (A-Z)", name, module))
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "failed", err.Error())
		return
	}
	log.Printf("[INFO] Control: request %d, %s %s, from %s", req.ID, what, when, peer(r))
	writeJSON(w, http.StatusAccepted, linkAnswer{Request: req, Status: cs.status()})
}

// waitLink answers once no change is under way, or after ?wait= (default
// at once, at most maxWait), with the status and whether it settled.
func (cs *controlServer) waitLink(w http.ResponseWriter, r *http.Request) {
	var wait time.Duration
	if s := r.URL.Query().Get("wait"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d < 0 {
			writeError(w, http.StatusBadRequest, "bad_request", "wait must be a duration such as 10s")
			return
		}
		wait = min(d, maxWait)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		ch := cs.g.linkChangedCh()
		s := cs.status()
		if s.settled() {
			writeJSON(w, http.StatusOK, map[string]any{"settled": true, "status": s})
			return
		}
		select {
		case <-ch:
		case <-timer.C:
			writeJSON(w, http.StatusOK, map[string]any{"settled": false, "status": cs.status()})
			return
		case <-r.Context().Done():
			return
		}
	}
}
