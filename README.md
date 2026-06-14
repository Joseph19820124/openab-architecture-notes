# OpenAB Architecture Notes

An independent, third-party deep-dive into the internals of
[**OpenAB (Open Agent Broker)**](https://github.com/openabdev/openab) — a Rust
ACP harness that bridges chat platforms (Discord/Slack/…) to any
[Agent Client Protocol](https://github.com/anthropics/agent-protocol)-compatible
coding CLI.

> **Scope & disclaimer.** This is an unofficial reading of the source, written
> to document *how the pieces fit together*. It is not affiliated with or
> endorsed by the OpenAB project. OpenAB is MIT-licensed; quoted snippets are
> for explanatory purposes.
>
> **Analyzed at commit** [`494b1e6`](https://github.com/openabdev/openab/commit/494b1e6c72d45bab92a9426e1be3719b6562bae0)
> (release `v0.8.5-beta.9`, 2026-06-13). File/line references are relative to
> that commit and may drift as the project evolves.

---

## TL;DR

- The **broker** and each **coding agent** are **always separate OS processes**
  — never the same address space. Communication is **ACP = JSON-RPC 2.0 over
  stdio**, newline-delimited.
- One **agent subprocess per conversation thread**, lifecycle-managed by a
  `SessionPool`.
- Capability negotiation is deliberately **minimal**: the client declares no
  capabilities and only reads back the agent's `loadSession` flag; model/mode
  options are discovered *after* the session is created via `configOptions`.
- Streaming is handled in **two layers**: a protocol-demux reader loop
  (which also **auto-approves permission requests**) and a semantic consumer
  that renders `Text / Thinking / ToolStart / ToolDone / ConfigUpdate` events.
- An optional **AgentCore bridge** tunnels the same stdio ACP over a
  **SigV4-signed WebSocket PTY** to a coding agent running in a remote AWS
  microVM — 3 processes across 2 machines.

---

## Table of contents

1. [Process model & address-space isolation](#1-process-model--address-space-isolation)
2. [ACP handshake & capability negotiation](#2-acp-handshake--capability-negotiation)
3. [Streaming notification handling](#3-streaming-notification-handling)
4. [The AgentCore remote bridge (stdio ⇄ WebSocket)](#4-the-agentcore-remote-bridge-stdio--websocket)
5. [Notable seams / potential issues](#5-notable-seams--potential-issues)

---

## 1. Process model & address-space isolation

**Answer to the core question: the broker and coding agents never share an
address space — and architecturally cannot.** The agents are arbitrary
third-party binaries (Claude Code, Codex, Gemini, Copilot, Kiro, …) in different
languages; they could not be linked into the Rust broker even in principle.

```
┌─────────────────────────┐         ┌──────────────────────────┐
│   openab (Rust broker)   │  spawn  │   coding agent (CLI)     │
│   long-lived process     │ ──────► │   claude-code / codex /  │
│                          │         │   gemini / kiro-cli …    │
│   one broker             │ stdin ─►│   (separate child proc)  │
│        ▲   │             │ ◄ stdout│                          │
│        │   ▼             │ JSON-RPC│   distinct binary / PID  │
│   SessionPool            │ newline │                          │
└─────────────────────────┘ -framed └──────────────────────────┘
       one thread  ←→  one agent subprocess (1:1)
```

### Evidence

- **The agent is `spawn`ed as a child process** with piped stdio —
  `src/acp/connection.rs:270`:
  ```rust
  let mut cmd = tokio::process::Command::new(command);
  cmd.args(args)
     .stdin(Stdio::piped())
     .stdout(Stdio::piped())
     .stderr(Stdio::piped())
     .current_dir(working_dir);
  ```
- **Deliberate isolation hardening** (which only makes sense for separate
  processes):
  - `setpgid(0,0)` puts the agent in its **own process group** so the whole
    tree can be killed (`connection.rs:289`).
  - `cmd.env_clear()` — the agent starts with a **clean environment**; only
    `HOME` / `PATH` / `USER` are passed through unless explicitly configured,
    to prevent credential leakage (e.g. `DISCORD_BOT_TOKEN`).
  - stderr is captured and logged separately.
- **One process per thread** — `src/acp/pool.rs:14`:
  ```rust
  struct PoolState {
      active: HashMap<String, Arc<Mutex<AcpConnection>>>, // thread_key → connection
      ...
  }
  ```
- `DESIGN.md` states it plainly: *"One CLI process per thread"*, *"agents cannot
  access each other's state"*, *"the agent is a subprocess, not a service"*.

---

## 2. ACP handshake & capability negotiation

Transport is JSON-RPC 2.0 over stdio, framed by newlines — `send_raw` writes the
payload + `\n` + flush (`connection.rs:423`). The `SessionPool` drives the
handshake right after spawning the agent.

### Sequence

```
broker (openab)                              coding agent (CLI, acp mode)
     │                                                  │
     │── spawn child (stdin/out/err piped) ───────────► │   pool.rs:236
     │                                                  │
     │──► initialize {                                  │   connection.rs:454
     │      protocolVersion: 1,                         │
     │      clientCapabilities: {},   ← client declares nothing
     │      clientInfo: {name:"openab", version:"0.1.0"}│
     │    }                                             │
     │ ◄──────────── result {                           │
     │                 agentInfo.name,                  │
     │                 agentCapabilities.loadSession    │   ← only capability read
     │               }                                  │
     │   self.supports_load_session = …                 │   connection.rs:472
     │                                                  │
     │   ┌─ if supports_load_session && saved sid ─┐    │
     │   ├─► session/load {sessionId,cwd,           │    │   connection.rs:642
     │   │     mcpServers:[]}                       │    │
     │   │   (non-error ⇒ success; else fall back)  │    │   pool.rs:254
     │   └─ otherwise ─────────────────────────────►│   │
     │──► session/new {cwd, mcpServers:[]}              │   connection.rs:486
     │ ◄──────────── result {                           │
     │                 sessionId,        ← used on every later request
     │                 configOptions[]   ← model/mode options
     │               }                                  │
     │   parse_config_options(result)                   │   connection.rs:500
     │                                                  │
     │   (optional) session/set_config_option ──────►   │   connection.rs:512
     │           {sessionId,configId,value}             │
     │           (RPC unsupported ⇒ "/model X" prompt)  │   connection.rs:548
     │                                                  │
     │══► session/prompt {sessionId, prompt:[blocks]} ► │   turn begins
     │ ◄════ streaming notifications ═══════════════════│
```

### Key points

- **Minimal, asymmetric negotiation.** `clientCapabilities: {}` — the client
  declares nothing. The agent side is consulted for exactly **one** capability,
  `agentCapabilities.loadSession`, which gates whether `session/load` is
  attempted vs. always doing `session/new`.
- **Model/mode options are discovered *after* the session exists**, from
  `session/new`'s `configOptions[]` (`protocol.rs:114 parse_config_options`).
  There is a **kiro-cli fallback** that synthesizes options from a
  `models.availableModels` / `currentModelId` shape.
- **Graceful degradation everywhere** (to tolerate heterogeneous CLIs):
  - `session/load` failure → fall back to `session/new` (`pool.rs:254`).
  - `session/set_config_option` unsupported → fall back to sending a
    `/model X` slash-command prompt (`connection.rs:548`).
- **Two deviations worth noting:**
  - **No `notifications/initialized`** is sent — the client goes straight from
    the `initialize` response to `session/new`.
  - **No `authenticate` step** on the stdio path — auth is delegated entirely
    to the agent CLI (which reads its own `~/.claude`, `~/.codex`,
    `~/.config/gh`, … via the inherited `HOME`).
- **Timeouts:** `session/new` gets **120 s**; all other requests **30 s**
  (`connection.rs:442`).

---

## 3. Streaming notification handling

After `session/prompt`, the agent streams messages until a final response.
OpenAB digests this in **two layers**.

```
agent stdout ─► [layer 1] reader loop (protocol demux) ─► mpsc ─► [layer 2] adapter consumer (semantic render) ─► chat
               connection.rs:158                                  adapter.rs:676
```

### Layer 1 — reader loop (`connection.rs:run_reader_loop`)

Each inbound JSON-RPC line is demultiplexed into three cases:

| Inbound | Handling |
| --- | --- |
| **request** `session/request_permission` | **auto-replied in place**, never surfaced upward |
| **response** (has `id`, matches a pending request) | resolve the `oneshot` *and* forward to the subscriber |
| **notification** (no `id`, e.g. `session/update`) | forward to the subscriber mpsc (`notify_tx`) |

**Permission auto-reply** is the heart of this layer (`connection.rs:16
pick_best_option`). OpenAB is an unattended harness, so every permission prompt
is auto-approved by selecting the most permissive option:

```
allow_always  >  allow_once  >  any non-reject option  >  (all rejects) → cancelled
no options field → default allow_always
```

The reply is the spec-shaped `{outcome:{outcome:"selected", optionId:"…"}}`.
This happens **synchronously in the reader task** and never reaches the UI.

### Layer 2 — adapter consumer (`adapter.rs:676`)

A `tokio::select!` reads the stream **while also running a liveness watchdog**:

```rust
loop {
  let notification = tokio::select! {
      msg = rx.recv()                    => …,        // normal stream
      _ = sleep(liveness_check_interval) => {          // watchdog
          if !conn.alive() { abandon_request(); break }       // agent died
          if elapsed > prompt_hard_timeout { abandon_request(); break }
          continue
      }
  };
  if let Some(id) = notification.id {       // id-bearing ⇒ final response
      if id != request_id { continue }      // stale response, drop (#732)
      if error { response_error = … }
      break;                                // turn complete
  }
  if let Some(event) = classify_notification(&notification) { … }  // render
}
```

`classify_notification` (`protocol.rs:224`) maps the raw `sessionUpdate` into an
`AcpEvent`:

| ACP `sessionUpdate` | `AcpEvent` | Rendered as |
| --- | --- | --- |
| `agent_message_chunk` | `Text(s)` | append to `text_buf`, trigger streaming update |
| `agent_thought_chunk` | `Thinking` | status "Thinking…" / 🤔 reaction |
| `tool_call` | `ToolStart{id,title}` | "Using X…" / tool reaction; record `ToolEntry(Running)` |
| `tool_call_update` (completed/failed) | `ToolDone{id,title,status}` | mark `ToolEntry` Completed/Failed |
| `tool_call_update` (other) | `ToolStart` | refresh title |
| `plan` | `Status` | ignored |
| `config_option_update` | `ConfigUpdate{options}` | update `conn.config_options` mid-turn |

> `tool_call` and later `tool_call_update`s are correlated by **`toolCallId`**
> (claude-agent-acp emits a placeholder title first, then refines it) so they
> render as one line rather than two.

### Two streaming modes

- **Native streaming** (platforms with a stream API, e.g. Slack assistant):
  `stream_begin` is lazily opened on the first `Text` event; deltas are
  coalesced and flushed every **400 ms** (`NATIVE_FLUSH_MS`).
- **Edit-streaming** (e.g. Discord, `adapter.rs:608`): send a `…` placeholder,
  then a background task `edit_message`s it every **1500 ms** with
  `compose_display(tool_lines + text_buf)`, tail-truncating when over the limit.

### Teardown (`adapter.rs:823+`)

```
on loop break:
  conn.prompt_done()               // clear subscriber (notify_tx = None)
  drop(buf_tx)                     // stop the edit-streaming task
  parse_output_directives(text_buf)// strip [[reply_to:id]] etc. meta-directives
  → assemble final message
```

---

## 4. The AgentCore remote bridge (stdio ⇄ WebSocket)

A feature-gated (`#[cfg(feature = "agentcore")]`) mode that runs the coding
agent in a remote **AWS Bedrock AgentCore microVM** instead of locally.

### Key insight: the bridge masquerades as a local ACP agent

`openab --agentcore-bridge` is a **separate subprocess** (`main.rs:115` →
`run_bridge`). The broker spawns it through the *same* local spawn path as any
other CLI — it can't tell the difference. Effectively
`[agent].command = "openab"`, `args = ["--agentcore-bridge", …]`.

The result is **3 processes across 2 machines**:

```
[ your pod / host ]                                  [ AWS AgentCore microVM ]
┌──────────┐  ACP/stdio  ┌──────────────────────┐  WSS/TLS   ┌──────────────────┐
│  broker  │────────────►│  bridge              │───────────►│  PTY shell       │
│ (openab) │◄────────────│ (openab --agentcore  │◄───────────│   └► kiro-cli acp│
└──────────┘  newline    │  -bridge)            │  binary    │      --trust-all │
              JSON-RPC    └──────────────────────┘  frames    └──────────────────┘
  ACP client              ACP server + WS client              ACP client
```

The bridge performs **two protocol translations**, playing opposite roles on
each side.

### WebSocket binary framing — 1-byte channel prefix

AWS's `InvokeAgentRuntimeCommandShell` exposes a PTY shell over WS. A 1-byte
prefix multiplexes the streams (`agentcore.rs:28`):

```
0x00 = STDIN    bridge → shell:  [0x00] + payload
0x01 = STDOUT   shell → bridge:  [0x01] + payload
0x02 = STDERR   shell → bridge:  [0x02] + payload (logged only)
```

All ACP JSON-RPC is wrapped into `CHANNEL_STDIN` frames going out and read from
`CHANNEL_STDOUT` frames coming back.

### `open_shell` — connect + remote cold-start (`agentcore.rs:427`)

Triggered by `session/new`:

1. **SigV4-signed WS upgrade** (`build_signed_request:651`): manual
   TCP → TLS (rustls) → `client_async`, to
   `wss://bedrock-agentcore.{region}.amazonaws.com/runtimes/{arn}/ws/shells?shellId=…`.
   `shellId = oab-{sha256(session_id)[..8]}` (deterministic). Auth via AWS
   default credential chain, header SigV4, service `bedrock-agentcore`, with the
   runtime session id in `x-amzn-bedrock-agentcore-runtime-session-id`.
2. **Send the launch command** (STDIN frame): `AGENT_CMD_PREFIX` —
   `stty -echo; copy kiro's sqlite; export XDG_DATA_HOME=/tmp; exec kiro-cli acp …`.
3. **The bridge then does its own ACP handshake with the remote kiro**: send
   `initialize` (note `protocolVersion: "2024-11-05"`, up to 5 retries to absorb
   cold-start latency) → `session/new` (cwd `/home/agent`, up to 120 s), and
   **captures kiro's internal sessionId**.
4. Spawn a **pump task**: continuously read WS, buffer `CHANNEL_STDOUT`, split on
   `\n`, and use `extract_json_object` (brace-counting) to **strip PTY noise**
   and recover clean JSON, forwarded via an mpsc `line_tx`.

### Double session-id rewrite

The broker sees the bridge's `agentcore-{ts}` sid; kiro has its own internal
sid. Before forwarding a prompt, `handle_prompt` **rewrites
`params.sessionId`** from the broker's to kiro's (`agentcore.rs:288`).

### `handle_prompt` — one turn's data path (`agentcore.rs:258`)

```
broker sends session/prompt
  → if session missing (shell died) → auto open_shell (reconnect)
  → allocate fresh kiro_id, rewrite sessionId
  → JSON + "\n" → [0x00] frame → WS to kiro
  → loop reading line_rx (300 s timeout):
      ├─ line.id == kiro_id  → final response: reply result/error under the
      │                        broker's original id, break
      └─ line has `method`   → streaming notification: forward verbatim to
                               broker stdout
```

The bridge **forwards notifications untouched** — the `agent_message_chunk` /
`tool_call` events seen by layer 2 above are produced by kiro *inside the
microVM* and tunneled losslessly back over WS → bridge stdio. The bridge only
keys on `id` to detect the terminal response.

### Resilience

| Mechanism | Implementation |
| --- | --- |
| shell unexpectedly closes | `handle_prompt` detects missing session → auto-reconnect |
| slow cold start | initialize retries 5×; session/new waits 120 s; per-prompt 300 s |
| `session/request_permission` | bridge also auto-approves `{approved:true}` |
| `line_rx` across `await` | `std::mem::replace` out and back to avoid `&mut self` borrow conflict |

---

## 5. Notable seams / potential issues

These are observations from reading the code, not confirmed bugs:

1. **Protocol-version mismatch across the bridge.** broker↔bridge uses
   `protocolVersion: 1` (integer); bridge↔kiro uses `"2024-11-05"` (an
   MCP-style string date). The two hops use different version conventions.

2. **`session/load` on the bridge is a no-op echo.** It just returns the same
   `sessionId` (`agentcore.rs:216`) without actually restoring remote state —
   yet `initialize` hardcodes `agentCapabilities: {loadSession: true}`. So the
   broker believes resume is supported, but the next prompt takes the reconnect
   path and opens a **fresh shell**; remote history is not truly resumed.
   (`runtime_session_id` is stored but `#[allow(dead_code)]`, commented "for
   future reconnect support".)

3. **Unattended auto-approval is absolute.** `pick_best_option` always selects
   the most permissive option. This is intentional for a headless broker, but it
   means prompt-injection that reaches a tool call is auto-confirmed — the
   security model leans entirely on sandbox/pod isolation + `env_clear()`, as
   `DESIGN.md` acknowledges.

---

## Design philosophy (takeaway)

OpenAB's unifying idea: **a single ACP/stdio abstraction that fully decouples
*what the agent is* and *where it runs* from the broker.** A local subprocess
and a remote AWS microVM look identical to the broker. That is why the broker
and agents are — by design and of necessity — separate processes that never
share an address space.
