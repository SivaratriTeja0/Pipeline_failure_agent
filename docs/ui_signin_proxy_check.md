# What the UI and the API see behind nginx (checked 2026-10-28)

Before building "sign-ins through the UI" (draft SPEC note, Part M), the UI's view of a proxied request was checked
on the real versions, locally and throwaway.

## Set-up

- Streamlit **1.65.0** (the repo's pin; the existing UI image), running a probe page that records
  `st.context.headers` in order and `st.context.ip_address`. No agent data involved.
- nginx **1.27.5** (`nginx:1.27-alpine`) with the README's UI block, minus TLS (plain HTTP; headers are unaffected).
- A WebSocket client opened a session and asked for one script run, three times per scenario: no extra header; a
  forged `X-Forwarded-For: 1.1.1.1` with a forged `X-Triage-Via: ui`; two forged `X-Forwarded-For` headers
  (`1.1.1.1, 2.2.2.2` and `3.3.3.3`) with the forged `X-Triage-Via`.
- Scenarios: **A** nginx on the same machine (nginx shares the Streamlit container's network and connects over
  127.0.0.1); **B** nginx on another host (its own container, 172.19.0.3; Streamlit at 172.19.0.2);
  **C** a local process connecting to Streamlit directly, no nginx; **D** the agent's API under uvicorn.
- Everything was published on 127.0.0.1 only and removed afterwards (containers, network, the nginx image).

## What arrived

| | X-Forwarded-For the page sees | X-Triage-Via | `st.context.ip_address` |
|---|---|---|---|
| A, no header | `172.17.0.1` | none | **`172.17.0.1`** |
| A, forged | `1.1.1.1, 172.17.0.1` | `ui` (forged, passed through) | `172.17.0.1` |
| A, two forged | `1.1.1.1, 2.2.2.2, 3.3.3.3, 172.17.0.1` | `ui` | `172.17.0.1` |
| B, no header | `172.19.0.1` | none | `172.19.0.3` (nginx) |
| B, forged | `1.1.1.1, 172.19.0.1` | `ui` | `172.19.0.3` |
| B, two forged | `1.1.1.1, 2.2.2.2, 3.3.3.3, 172.19.0.1` | `ui` | `172.19.0.3` |
| C, no header | none | none | `None` |
| C, forged | `1.1.1.1` | `ui` | **`1.1.1.1`** |
| C, two forged | `1.1.1.1, 2.2.2.2` and `3.3.3.3` (two headers) | `ui` | **`3.3.3.3`** |
| A with `FORWARDED_ALLOW_IPS=` (empty), all three | as in A | as in A | **`None`** |

Header order through nginx, every time: `Upgrade`, `Connection`, `Host`, `X-Forwarded-For` (the four nginx sets),
then the client's own headers in the order sent (`Sec-Websocket-*`, `X-Triage-Via`, `User-Agent`, ...). `Host` was
`127.0.0.1` (`$host`).

## Findings

1. **nginx appends, as configured.** `$proxy_add_x_forwarded_for` keeps whatever the client sent (several headers
   joined into one comma list) and adds the address it saw on the right. The right-most entry is the only one nginx
   vouches for.
2. **nginx passes a forged `X-Triage-Via` through.** The UI receives whatever the browser sent; it must never copy it.
3. **`st.context.ip_address` is not the TCP peer.** Streamlit 1.65 runs on uvicorn, whose proxy-header handling is on
   by default and trusts `127.0.0.1` (environment variable `FORWARDED_ALLOW_IPS`, default `127.0.0.1`). From a
   loopback peer, uvicorn replaces the client address with the right-most `X-Forwarded-For` entry before Streamlit
   sees it; Streamlit then reports `127.0.0.1` and `::1` as `None`. So behind a local nginx (A) the page gets the
   browser's address, and a local process connecting directly (C) can choose any address by sending the header.
   From a non-loopback peer (B) the real TCP peer is reported.
4. **With `FORWARDED_ALLOW_IPS=` (empty) uvicorn leaves the address alone**: behind the local nginx the page gets
   `None` (the loopback peer), whatever the client sent.
5. **The agent's API has the same uvicorn default (scenario D).** Started as `python -m uvicorn api.main:app` with
   `TRUSTED_PROXIES` empty, 11 failed sign-ins from 127.0.0.1, each with a different forged `X-Forwarded-For`, all got
   401 and none 429: uvicorn handed the API the forged address as the client, so the per-client limit never
   triggered (its access log shows `198.51.100.x`). With `--no-proxy-headers` the 11th got 429, as SPEC Part M
   intends. Remote clients are not affected (uvicorn trusts only 127.0.0.1), but a process on the same machine, or a
   local proxy, is, contrary to "with the list empty, X-Forwarded-For is ignored".

## What this means for the design

Both servers must run with uvicorn's proxy-header handling off (API: `--no-proxy-headers`; UI:
`FORWARDED_ALLOW_IPS=` empty), so the only code that reads `X-Forwarded-For` is the agent's own `TRUSTED_PROXIES`
rule. The UI then sees the real peer (`None` for loopback, which counts as a listed proxy only when 127.0.0.1 or ::1
is listed), takes the browser address from the `X-Forwarded-For` nginx appended by the right-most untrusted hop rule,
and never forwards an incoming `X-Triage-Via`.
