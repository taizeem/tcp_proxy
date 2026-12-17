# tcp-proxy

A TCP reverse proxy written from scratch in Python (`socket` and `asyncio`, no
proxy frameworks), built as a systems-programming learning project.

It accepts TCP connections, opens its own connection to a backend, and copies bytes
in both directions without interpreting them, so it works for HTTP, TLS, databases,
or any other TCP protocol.

## Features

- Bidirectional forwarding with **backpressure** (a slow reader slows its sender)
  and correct **half-close** handling (EOF is forwarded per direction)
- Many simultaneous clients on a single thread (`asyncio`)
- Connect timeout (covering DNS), idle timeout, connection limit
- Graceful shutdown on SIGINT/SIGTERM: stop listening, drain, then cancel
- Multiple backends with round-robin balancing, connect-time failover,
  passive failure tracking, optional active TCP health checks
- TLS passthrough: encrypted bytes are forwarded untouched
- Structured per-connection log lines, periodic and final statistics;
  payload bytes are never logged

## Requirements and installation

Python 3.11 or newer and [uv](https://docs.astral.sh/uv/). Linux or macOS
(signal handling uses Unix APIs; the descriptor-leak test needs Linux `/proc`).

```bash
git clone https://github.com/taizeem/tcp_proxy
cd tcp-proxy
uv sync
```

## Usage

```bash
uv run python -m tcp_proxy --listen 127.0.0.1 --port 8080 \
    --backend 127.0.0.1 --backend-port 9000
```

Several backends, with health checks and periodic statistics:

```bash
uv run python -m tcp_proxy --backend 10.0.0.1 --backend-port 9000 \
    --extra-backend 10.0.0.2:9000 --extra-backend "[::1]:9000" \
    --health-interval 5 --stats-interval 60
```

## Configuration

| Option | Default | Meaning |
|---|---|---|
| `--listen ADDRESS` | `127.0.0.1` | Address to listen on (`0.0.0.0` = all interfaces) |
| `--port PORT` | `8080` | Port to listen on (`0` picks a free port) |
| `--backend HOST` | required | Backend address or hostname |
| `--backend-port PORT` | required | Backend port |
| `--extra-backend HOST:PORT` | none | Additional backend (repeatable). IPv6 as `[::1]:9000` |
| `--backend-cooldown SECONDS` | `10.0` | How long a failed backend is skipped |
| `--health-interval SECONDS` | `0` (off) | Probe every backend with a TCP connect this often |
| `--connect-timeout SECONDS` | `5.0` | Limit for DNS plus connecting, per backend tried |
| `--idle-timeout SECONDS` | `300.0` | Close connections with no traffic in either direction; `0` disables |
| `--max-connections N` | `256` | Extra clients are accepted and closed immediately |
| `--shutdown-grace SECONDS` | `10.0` | Drain time on SIGINT/SIGTERM before cancelling |
| `--stats-interval SECONDS` | `0` (off) | Log a statistics summary this often |
| `--log-level LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` |

Exit status: `0` clean shutdown, `1` failed to start (for example port in use),
`2` invalid arguments, `130` interrupted a second time during shutdown.

Each connection uses about two file descriptors. The proxy warns at startup if
`2 × max-connections + 20` exceeds `ulimit -n`.

## Logging and statistics

Each connection produces three INFO lines with stable `key=value` fields:

```
accepted client=127.0.0.1:51000 active=1
connected client=127.0.0.1:51000 via=127.0.0.1:51234 backend=127.0.0.1:9000
closed client=127.0.0.1:51000 backend=127.0.0.1:9000 outcome=completed duration=1.25s to_backend=5 to_client=5 active=0
```

`outcome` is one of `completed`, `idle_timeout`, `cancelled`, `backend_failed`,
`reset`, `error`; the last three are logged at WARNING. Payload bytes are never
logged at any level.

## Architecture

```
 Client ──conn #1──▶ [ Proxy ] ──conn #2──▶ Backend (chosen by the pool)
 Client ◀────────── [ pump ×2 ] ◀────────── Backend
```

Every client gets two independent TCP connections and two `pump` tasks, one per
direction. A pump reads a chunk, writes it, and awaits `drain()` before reading
again, which is how backpressure travels end to end. EOF becomes a half-close
(`write_eof`); an error aborts both sockets. One idle deadline is shared by both
directions and reset by any traffic.

| Module | Responsibility |
|---|---|
| `async_proxy.py` | The proxy: `Proxy`, `handle_client`, `relay`, `pump`, `serve`, health checks |
| `pool.py` | Backend list, round-robin rotation, failure cooldown, panic mode |
| `stats.py` | Per-connection record, outcomes, proxy-wide counters |
| `config.py` | Option definitions, validation, the `Config` type |
| `cli.py`, `__main__.py` | Entry point, exit codes, descriptor-limit check |
| `logging_config.py` | Logging setup for the `tcp_proxy` logger tree |
| `backend.py` | Blocking backend connector and shared connect-error descriptions |
| `server.py`, `connection.py`, `forwarding.py` | The blocking, thread-based implementation, kept as a reference for comparison with the asyncio version |

Design rules worth knowing before changing the code:

- There is no `await` between the connection-limit check and adding the task to
  the active set. That is what makes the limit race-free without locks.
- Per-connection cleanup lives in `finally` blocks, so it runs on success, error
  and cancellation alike.
- The default outcome of a connection record is `error`, so a forgotten code path
  shows up as a failure rather than a success.

## Limitations

- Round-robin ignores load; there are no weights and balancing is per connection.
- Failover happens only when connecting. A backend that dies mid-connection ends
  that connection (`reset`); it is never replayed elsewhere.
- Health checks are bare TCP connects: they prove the port accepts connections,
  not that the application works.
- `--connect-timeout` applies to each backend, so several unresponsive backends
  multiply the wait. A client that leaves while the proxy is still connecting
  is noticed only once relaying starts.
- The proxy connects to a backend as soon as a client connects, before any data.
- Backends see the proxy's address, not the client's (no PROXY protocol).
- No TLS termination, no protocol awareness, no rate limiting, no IPv6-specific
  listen handling beyond what `asyncio.start_server` provides.
- A second SIGTERM during shutdown terminates the process without cleanup.

## Testing

```bash
uv run pytest            # everything
uv run pytest -k tls     # a subset
uv run ruff check .      # lint
uv run mypy tcp_proxy    # types
```

The suite covers unit behavior, end-to-end data integrity (32 MiB checked by
SHA-256), concurrency (many simultaneous clients), fault injection (resets,
unresponsive backends, backend shutdown), slow clients and backpressure, graceful
shutdown with real signals, a real `python -m tcp_proxy` subprocess, TLS
passthrough with generated certificates, and a file-descriptor leak check.
All tests run over loopback, so they do not exercise packet loss or latency.