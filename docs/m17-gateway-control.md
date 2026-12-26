# m17-gateway control service

The control service lets a program on the same machine (a dashboard, or a shell script through `m17-gateway -ctl`) link, relink and unlink the reflector while the gateway runs, without restarting it. The modem stays open, so RF carries on throughout. [control-service.md](control-service.md) is the design behind it.

It's off by default. Turn it on in the [`[Control]` section](m17-gateway-configuration.md#control) and restart the gateway once.

## What it changes, and what it doesn't

- **Only the link.** Frequencies, the modem, the callsign and the rest still come from the configuration file and need a restart.
- **Not saved.** `[Reflector]` stays the reflector the gateway links to when it starts. After a restart it links there again. To make a change last, edit the file as well.
- **A local over stays with the reflector it started on.** If the link changes during it (with `now`), the rest of that over isn't sent to the new reflector.
- **Calls aren't cut off.** A change asked for while a radio is transmitting, a reflector stream is being relayed, or the gateway is speaking (an echo, an announcement) waits until the channel is clear, then goes through. Ask for `now` to change at once.
- **The last request wins.** A request made while another is still waiting replaces it.
- **Mistakes change nothing.** A reflector that isn't in the host files, or a bad module, is refused at once, and the link stays as it was.
- **Reported as usual.** The change is logged, written to `dashboard.log`, published on MQTT as a `link` message with reason `remote`, and announced on the air unless `AnnounceLinks=false`.
- **Host files are re-read when they change**, so a reflector added to `M17Hosts.txt` or `OverrideHosts.txt` can be linked to without a restart.

## Who may use it

The service listens on a Unix socket, `/run/m17-gateway/control.sock` by default, and nowhere else: there's no network port. Whoever can open the socket can change the link, so the socket's owner, group and mode are the access control. The sample ini sets the group to `m17-gateway-control` (`[Control] Group`), the group the package already lets start, stop and restart the service, and the package puts the service user in it; add a user to it with `sudo usermod -aG m17-gateway-control <user>`. Each request is logged at INFO with the user and process that sent it.

## From the shell

```
m17-gateway -ctl status
m17-gateway -ctl reflectors M17-        # names containing "M17-"
m17-gateway -ctl link M17-M17 C         # waits for the channel to be clear
m17-gateway -ctl -now link M17-XOR A    # changes at once, cutting a call off
m17-gateway -ctl unlink
m17-gateway -ctl wait 15s               # until the change has been made
```

`-ctl` finds the socket from `-config` (default `./gateway.ini`) or `-socket`. It prints the service's JSON answer and exits 0 when the request was accepted, 1 when it was refused or the service can't be reached, 2 for a usage mistake.

## The interface

HTTP with JSON bodies over the socket, for example `curl --unix-socket /run/m17-gateway/control.sock http://localhost/v1/status`. Paths start with `/v1`; a later, incompatible version would use `/v2`.

| Request | Answer |
|---|---|
| `GET /v1/status` | `200`, the status (below) |
| `GET /v1/reflectors[?q=text]` | `200`, `{"reflectors": [{"name", "server", "port", "override"}]}`, by name; `q` keeps names containing it (any case). `override` is true for an entry from `OverrideHostFile`. |
| `PUT /v1/link` with `{"reflector": "M17-M17", "module": "C", "when": "idle"}` | `202`, `{"request": {"id", "reflector", "module", "now"}, "status": …}`: accepted, and made now or once the channel is clear. `when` is `idle` (the default) or `now`; the module may be empty. |
| `DELETE /v1/link[?when=now]` | `202` as above: unlink, leaving the gateway RF only. |
| `GET /v1/link?wait=15s` | `200`, `{"settled": true\|false, "status": …}` as soon as no change is waiting and the link isn't still being made, or when the wait (at most a minute) runs out. Without `wait` it answers at once. |

The status:

| Field | Meaning |
|---|---|
| `callsign` | The gateway's callsign |
| `state` | `linked`, `linking` (waiting for the reflector to answer), `refused` (the reflector refused the link; the gateway doesn't try again) or `unlinked` |
| `reflector`, `module` | The current link, when there is one |
| `legacy` | Once linked and probed: whether the reflector is a legacy one, which forwards only broadcasts and no packets (see the README) |
| `pending` | The request waiting for the channel, or `null` |
| `last` | `{"id", "error", "at"}`: how the last request that was made went; `error` is there only if it failed |
| `busy` | Whether a change now would cut something off |

Errors are `{"error": {"code", "message"}}`:

| Status | `code` | When |
|---|---|---|
| `400` | `bad_request` | A body that isn't the JSON above, an unknown field, a missing reflector, a bad `when` or `wait` |
| `400` | `bad_reflector` | The name and module aren't a valid reflector address (the module must be `A`–`Z`) |
| `404` | `unknown_reflector` | The reflector isn't in the host files |
| `404` | `not_found` | No such path |
| `405` | `method_not_allowed` | A path that exists, with the wrong method |

Requests and outcomes are separate because linking takes a few seconds: `PUT` and `DELETE` answer as soon as the request is accepted, and `GET /v1/link?wait=` or MQTT's `link` messages tell how it went.
