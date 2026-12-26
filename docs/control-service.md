# Local control service for m17-gateway: proposal

**Status:** implemented on branch `control-service` (phases 1 to 3); [m17-gateway-control.md](m17-gateway-control.md) documents the result. Phase 4 (reload) is not done. Decisions taken while implementing are at the end.

## Problem

The gateway links to the reflector in `[Reflector]` at startup and stays there. To change or drop the link, an operator or a dashboard rewrites `m17-gateway.ini` and restarts the service. A restart also closes and reopens the modem, so RF goes down for a few seconds, and a restart during an over cuts it off. Dashboards (rpi-dashboard, m17-admin, FerroSpot) can watch the gateway through `dashboard.log` and MQTT, but they can't control it.

## Goal

Let a local program link, relink and unlink the reflector while the gateway runs, without restarting it or touching the modem, and ask what the gateway is linked to and what it could link to.

## Non-goals

- Remote (network) control. The service is local to the host or container.
- Changing settings other than the link (frequencies, modem, callsign). Those stay in the configuration file and need a restart.
- Link commands from the radio (`M17-XXX C`, `UNLINK` as a destination). They could use the same core but change what radio users can do on air, so they're a separate proposal.
- ~~An MQTT command topic.~~ Added (see Amendments): MQTT commands are a second front end on the same core.
- Writing the configuration file. A runtime link is not persistent (requirement 6).

## Requirements

1. **No restart, no modem reopen.** Linking, relinking and unlinking replace the reflector client only. The modem, the decoder and RF-only operation carry on throughout.
2. **One owner of the link.** Every change goes through one path in the gateway, whoever asks: startup, the control service, and later a reload or RF commands. Requests never race; the last one wins.
3. **Calls aren't cut off by default.** A change asked for during an RF or network stream, an echo or an announcement waits until it ends. A caller can ask for an immediate change instead.
4. **Errors don't stop the gateway.** An unknown reflector, a bad module or a refused link at run time is an answer to the caller, and the current link stays as it was. An unknown reflector at startup stays fatal, as now.
5. **Changes are reported as today.** Every change goes through the existing reporter (log, `dashboard.log`, MQTT `link` with a reason such as `remote`) and the spoken announcements, so existing dashboards see it unchanged. Closing the old client during a switch is not reported or announced as the gateway stopping.
6. **Runtime links are not persistent.** `[Reflector]` remains the startup link, and the gateway links there again after a restart. A caller that wants a change to persist edits the configuration file itself.
7. **Local and permissioned.** The socket is reachable only from the local host, and access is governed by operating-system permissions (the existing `m17-gateway-control` group), not by a shared secret in the configuration file.
8. **Request and outcome are separate.** Linking takes seconds (CONN/ACKN, the legacy probe). A request returns at once with whether it was accepted, queued or refused; the outcome is readable from status, and a caller can wait for it.
9. **Reflector lookup.** A caller can list the reflectors and modules the gateway could link to, from the same host files (override file first) it resolves names with, so a UI never offers a name the gateway would refuse.
10. **Testable without hardware.** The link core and the service are tested with the dummy modem and a fake reflector, including switching mid-stream, a refused link, an unknown name and unlinking, under `go test -race`.
11. **Documented.** The configuration doc, the sample ini and the commands doc (or a new `docs/m17-gateway-control.md`) describe the settings and the interface.

## Architecture changes

### Link manager

Today `NewGateway` resolves the host, creates the `inet.Client` and connects it inline. `g.inetClient` is a plain field that the RF, network, packet and status paths read (about 22 places) without a lock, and `inet.Client` is single-use: `Close()` stops it reconnecting for good.

Proposed:

- Move link setup into one function, for example `setLink(name, module, reason)`, that resolves the name (override host file, then host file), validates it, creates and connects a new client, swaps it in and closes the old one. Startup calls it with `startup`.
- Make the current client safe to swap at run time: an atomic pointer read once per use, or all network access through one goroutine. A frame arriving during a switch goes to the new client or is dropped; it never reaches a closed one.
- Unlink is a switch to no client: the gateway carries on RF-only, the existing "no reflector configured" mode.
- Per-link state that lives on the client today (legacy detection, `EncodedName`, the probe) moves with it, so each new link probes afresh.

### Idle gating

The gateway already knows when it's busy (`Idle`, `RFStreamRX`, `Echo`, `LocalCommand`, network streams, the announcement queue). A pending change is held while it isn't idle and applied at the next idle moment; a newer request replaces a held one. An immediate request applies at once and ends the stream in progress cleanly, as a lost link does today.

### Reporting and announcements

- Add a reason for control requests (`remote` is already reserved in `docs/mqtt-design.md`).
- `linkEvent` reports the client's `EventClosed` as `unlinked` with the reason the gateway uses when it stops. During a switch the old client's close is suppressed, or reported with the request's reason, and only the outcome is announced once ("linked to …", or "not linked" for an unlink).

### Host files

Lookup and resolution read the same `inet.Hostfile` data. Optionally the files are re-read when they change on disk or on request, since installers and dashboards refresh `M17Hosts.txt` while the gateway runs. Re-reading never changes the current link.

### Configuration

A new section, for example:

```ini
[Control]
Enable=false
Socket=/run/m17-gateway/control.sock
```

### Packaging

- systemd: `RuntimeDirectory=m17-gateway` for the socket; optionally `ExecReload=` (phase 4).
- The socket's group is `m17-gateway-control`, mode 0660, matching the polkit rule that already lets that group start, stop and restart the service.

## Control interface (sketch)

HTTP with JSON over a Unix domain socket. File permissions give requirement 7 without tokens; no TCP port is opened, so nothing on the network or in a local browser (CSRF, DNS rebinding) can reach it; Go's standard library serves HTTP on a Unix listener; `curl --unix-socket` and any HTTP client work.

| Request | Meaning |
|---|---|
| `GET /v1/status` | Link state (linked, linking, unlinked, refused), reflector and module, legacy or current reflector, any pending change, whether the gateway is busy |
| `GET /v1/reflectors` | Names and modules from the host files, optionally filtered |
| `PUT /v1/link` `{"reflector", "module", "when": "idle"\|"now"}` | Link or relink: accepted or queued, or refused for an unknown name or bad module (nothing changes) |
| `DELETE /v1/link` | Unlink: RF only until the next request or restart |
| `GET /v1/link?wait=<duration>` | Wait for the pending change's outcome |

A small client in the binary, for example `m17-gateway -ctl status` or `-ctl link M17-M17 C`, gives shells and scripts the same access. Versioning by path (`/v1`) lets the interface grow without breaking callers.

## Security

- On by default (see Amendments); socket only, no TCP.
- The socket's directory and file modes are the access control.
- Each request is logged at INFO with the peer's user (`SO_PEERCRED`) and what it asked for.
- Request bodies are small and bounded; malformed requests are refused without side effects.

## Testing

- Unit: link manager transitions, idle gating (during an RF stream, a network stream, an echo), last request wins, unknown and refused reflectors, unlink, de-duplicated reports and announcements.
- Service: requests against an `httptest` server on a temporary Unix socket.
- Integration: dummy modem plus a local reflector (`m17-inet`) or a fake one, switching modules while traffic plays.
- Hardware: an MMDVM board and an SX1255, switching during an over, checking that RF never drops.

## Phases

Each phase is its own pull request and leaves the gateway working.

1. **Refactor, no behaviour change.** Link manager and swappable client; startup uses them.
2. **Runtime relink.** Idle gating, reasons, error handling, de-duplicated reporting; exercised by tests.
3. **Control service.** `[Control]`, the socket API, the `-ctl` client, docs and sample ini.
4. **Optional reload.** `SIGHUP` (`systemctl reload`) re-reads `[Reflector]` and the host files and relinks through the same path, for setups that prefer editing the file; `reload` added to the polkit rule.

## Open questions

1. Should an immediate change be allowed, or is waiting for idle the only behaviour?
2. Does a held change need its own timeout (a stuck stream), or does the existing stream timeout cover it?
3. Should host files be re-read on change automatically, or only on request?
4. Is `remote` the right reason, or should the service have its own (for example `control`)?
5. Is a second, read-only socket (status and lookup) useful for unprivileged dashboards?
6. How does this fit the plans for m17-admin?

## First consumer: FerroSpot

FerroSpot runs m17-gateway in its container and offers M17 link control today as "edit the config, restart when idle". With this service it would:

- talk to the socket inside the container (no port, no network exposure);
- switch its M17 link provider from restart to live, keeping restart as the fallback when the socket is absent;
- fill its reflector picker from `GET /v1/reflectors`;
- show outcomes through the MQTT `link` events it already reads.

That is the end-to-end check: link, relink and unlink from a web UI, with the dashboard's link card updating from the gateway's own status.

## Decisions taken while implementing

Each took the simpler choice and is easy to revisit.

1. **Immediate changes are allowed** (`when: now`), off by default (open question 1).
2. **No separate timeout for a held change.** "Busy" is judged from timers, not the gateway state: a local RF frame within `RXHoldoff`, a reflector stream (which times out after a second without frames), or the gateway's own voice. A missed EOT can't hold a change forever (question 2).
3. **Host files are re-read when they change on disk**, checked when a reflector is looked up or listed; a file that can't be read keeps its last good copy (question 3).
4. **The reason is `remote`**, as reserved in `docs/mqtt-design.md` (question 4). A switch reports `unlinked`/`remote` for the old link, then `linking`/`remote` and the usual `established` for the new one; `dashboard.log` gets Disconnect and Connect. A replaced client's own events are ignored, so its close isn't reported as the gateway stopping.
5. **One socket**, with owner, group and mode from `[Control]` (question 5). A read-only socket can come later if a dashboard needs it.
6. **The client is an atomic pointer**, read once per use; one goroutine applies requests, so changes never interleave.
7. **Asking for the link the gateway already has changes nothing**, so a dashboard can send its whole state without causing a relink.
8. **An unlink is announced** ("… is unlinked"), and a new link is announced even when the old one ended with the same event.

## Amendments (2026-12-26)

1. **Two front ends on one control API.** The upstream author prefers control over MQTT, following MMDVMHost, so MQTT commands (`<Name>/command` → `<Name>/response`) are added alongside the socket. Both call one control API (`ctlapi.go`: status, reflectors, link, unlink, errors); a front end only parses its own requests and encodes answers, so they can't drift apart. The user documentation is split the same way: [m17-gateway-control.md](m17-gateway-control.md) (the interface), [m17-gateway-control-socket.md](m17-gateway-control-socket.md) and [m17-gateway-control-mqtt.md](m17-gateway-control-mqtt.md).
2. **Defaults.** The socket is on by default: it opens no port, the kernel limits it to root and the `m17-gateway-control` group, and a missing directory only means running without it (a warning, also from `-check-config`). MQTT commands are on whenever MQTT is (`[MQTT] Commands=true`), matching MMDVMHost; MQTT itself stays off by default, and the docs ask for a broker ACL on `<Name>/command`, since a broker usually lets any local client publish.
3. **Retained commands are ignored,** so one left on the broker isn't replayed at every connection; empty messages (clearing one) get no answer.
