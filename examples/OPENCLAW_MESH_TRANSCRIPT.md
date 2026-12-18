# Live OpenClaw mesh transcript

Produced by `node examples/openclaw-mesh.mjs` on 2026-12-18 against the LAN broker
`nats://nats.my:4222` (NATS 2.15.4, JetStream enabled). Unlike
[`TRANSCRIPT.md`](./TRANSCRIPT.md), where the agents are canned handlers, every reply
here came from a **real OpenClaw agent turn**:

| A2A agent id | OpenClaw agent | Model used | Served by |
| --- | --- | --- | --- |
| `oc-researcher` | `researcher` | `bifrost/deepseek/deepseek-flash` | `openclaw-a2a-agent` process |
| `oc-reviewer` | `reviewer` | `bifrost/deepseek/deepseek-flash` | `openclaw-a2a-agent` process |

Two separate `openclaw-a2a-agent` processes, one orchestrating client, no HTTP
endpoints anywhere. The model override is needed on this host because the agents'
configured litellm auth profile is currently unavailable — the adapter passes
whatever `--model` it was given and otherwise stays out of the way.

```
=== A2A over NATS — live OpenClaw mesh (nats://nats.my:4222) ===

== 1. start two adapter processes ==

== 2. discovery ==
    [openclaw-a2a] oc-researcher → openclaw:researcher
    [openclaw-a2a] card: Researcher (OpenClaw)
    [openclaw-a2a] skills: research
    [openclaw-a2a] broker: nats://nats.my:4222
    [openclaw-a2a] oc-reviewer → openclaw:reviewer
    [openclaw-a2a] card: Reviewer (OpenClaw)
    [openclaw-a2a] skills: review
  live agents on the bus: Researcher (OpenClaw), Reviewer (OpenClaw)
  Researcher (OpenClaw) → skills: research
  Reviewer (OpenClaw) → skills: review
  binding: https://github.com/a2a-overnats/bindings/nats/v1

== 3. streaming research task to oc-researcher ==
  [status] TASK_STATE_WORKING
  [status] TASK_STATE_WORKING — running openclaw agent "researcher"…
  [artifact] openclaw-reply: 843 chars
  [status] TASK_STATE_COMPLETED — - **What:** An open standard for communication and interoperability between independent, p
  final state: TASK_STATE_COMPLETED
  reply:
    - **What:** An open standard for communication and interoperability between independent,
      potentially opaque AI agent systems—agents built on different frameworks can discover,
      talk to, and collaborate with each other securely.
    - **How:** Agents publish *Agent Cards* (capabilities, endpoints, auth) for discovery and
      then exchange tasks, messages, and artifacts over the wire (JSON-RPC 2.0 / gRPC /
      HTTP+JSON); it targets agent-to-agent collaboration and complements MCP, which connects
      agents to tools.
    - **Status:** Originated by Google and now hosted by the Linux Foundation; current spec
      release is 1.0.x (v1.0.0 with a 1.0.1 fix release dated 28 May 2026).

    Sources: [a2a-protocol.org](https://a2a-protocol.org/), [spec overview](https://a2a-protocol.org/latest/specification/), [GitHub a2aproject/A2A](https://github.com/a2aproject/A2A).

== 4. hand the research to oc-reviewer (sync send) ==
    [openclaw-a2a] task 8e581d64-…: openclaw:reviewer session=agent:reviewer:a2a-3d8d5770-…
    [openclaw-a2a] task 8e581d64-…: completed in 27681ms (3108 chars)
  reviewer says (TASK_STATE_COMPLETED):
    ## Review: 3 A2A bullets

    **Overall:** Accurate and well-sourced. No blocking factual errors. One date nuance could
    confuse readers, and two optional precision improvements.

    ### Findings
    1. **Status — date ambiguity (minor, worth fixing)**
       - Claim: "1.0.1 fix release dated 28 May 2026".
       - Evidence: GitHub API shows `v1.0.1 published_at: 2026-05-28T11:34:36Z`, but the release
         notes body and changelog heading both say `(2026-05-26)`.
       - Repair: say "v1.0.1 patch published 28 May 2026 (changelog dated 26 May 2026)".
    2. **Status — precision (optional)**
       - "current spec release is 1.0.x" → name the exact version: 1.0.1 (patch of 1.0.0,
         released 12 March 2026); "donated in June 2025" would add useful precision.
    3. **How — MCP characterization (optional completeness)**
       - "complements MCP, which connects agents to tools" → "…to tools and data."
    4. **How — protocol features (optional completeness)**
       - The bullets omit streaming (SSE), long-running/async tasks and push notifications.

    ### What checks out
    - **What:** nearly verbatim from spec §1. **How:** Agent Cards match spec §2.2; the three
      v1.0 bindings (JSON-RPC, gRPC, HTTP+JSON/REST) are correct. **Status:** Google-originated,
      Linux-Foundation hosted, v1.0.1 latest — all confirmed.

== 5. follow-up in the SAME context → same OpenClaw session ==
    [openclaw-a2a] task db793a64-…: openclaw:researcher session=agent:researcher:a2a-f84cc2c3-…
    [openclaw-a2a] task db793a64-…: completed in 1159ms (14 chars)
  researcher: Three bullets.
  (task db793a64… reuses context f84cc2c3…)

== 6. cancel a long task ==
    [openclaw-a2a] task 9d801c7a-…: openclaw:researcher session=agent:researcher:a2a-e70ca0ae-…
    [openclaw-a2a] task 9d801c7a-…: canceled by client request
  task 9d801c7a… after tasks/cancel: TASK_STATE_CANCELED

done.
    [openclaw-a2a] withdrawing oc-researcher…
    [openclaw-a2a] withdrawing oc-reviewer…
```

## What each step proves

1. **Discovery** — both adapters publish an Agent Card on
   `a2a.v1.discovery.advertise`; `listLiveAgents()` sees them without any address being
   configured on the client (the window must cover at least one 15 s heartbeat).
2. **Streaming + artifacts** — `message/stream` produced a WORKING update before the turn
   and the reply as an `openclaw-reply` artifact; the terminal status carried the text too.
3. **Agent-to-agent handoff** — the orchestrator passed researcher output into a reviewer
   task; the reviewer's answer shows it actually read and checked the claims.
4. **Context continuity** — the follow-up was a **new task** in the **same `contextId`**
   (`f84cc2c3…`), which the adapter mapped to the same OpenClaw session key
   `agent:researcher:a2a-f84cc2c3…`; the agent answered "Three bullets." — it remembered
   turn 1. 1.1 s duration also shows this is the same session being resumed, not a cold start.
5. **Cancellation** — `tasks/cancel` on a running long task killed the CLI child within the
   poll interval and the task landed on `TASK_STATE_CANCELED` (verified by `tasks/get`).

## Caveats visible in this run

- **Coarse progress.** The OpenClaw CLI hands back the assistant text when the turn ends,
  so there is one WORKING update, not a token stream. A gateway-side event feed would be
  needed for finer streaming.
- **Turn latency is model latency** — 5.4 s and 27.7 s here. The client's default request
  timeout (120 s) is fine, but callers should raise it for long tasks (`--timeout-sec`).
- **Cancel stops our side.** Killing the `openclaw agent` process stops the adapter from
  reporting; the gateway-side run is not aborted (no verified CLI for that in 2026.12.14).
- The adapter talks to OpenClaw **only** through `openclaw agent --json`, whose two envelope
  shapes (success / `ok:false`) are covered by unit tests.
