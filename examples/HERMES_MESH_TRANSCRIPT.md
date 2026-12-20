# Cross-adapter live mesh: Hermes ↔ OpenClaw

Captured 2026-12-20 from `node examples/hermes-mesh.mjs` against `nats://nats.my:4222`
(docker container `nats`, JetStream on). **Real agents, real models, no mocks:**

- `hermes-researcher` — a real Hermes Agent served by `hermes-a2a-agent`
  (one `hermes chat --format stream-json` turn per task; profile default model
  `openrouter/glm-flash-latest`, `--max-turns 6`).
- `oc-reviewer` — a real OpenClaw agent (`reviewer`) served by `openclaw-a2a-agent`
  (model override `bifrost/deepseek/deepseek-flash`, as in `OPENCLAW_MESH_TRANSCRIPT.md`).

Verified hermes CLI surface (`hermes chat --help` + live probes, 2026-12-20):
`--query-file -` (prompt on stdin), `--format stream-json` (JSONL events, implies
`--quiet`), `--resume <session_id>` (session continuity), `--model`, `--max-turns`,
`--source tool`. Two probed behaviours worth knowing: on provider/gateway errors the
process still exits 0 but the result event carries `exit_code: 2` + an `error` string
(the adapter parses that as a task failure), and `--run-budget` is rejected by some
gateway providers — so the adapter enforces its own watchdog instead.

What the run proves:

1. **discovery** — both adapters run `--durable`; both cards are in the JetStream
   index and `listLiveAgents()` returns them instantly.
2. **streaming** — `message/stream` to the Hermes agent: WORKING update, artifact,
   COMPLETED.
3. **cross-adapter handoff** — the OpenClaw reviewer consumes the Hermes research
   text via `message/send` and returns a real fact-checked review with citations.
4. **context memory** — a follow-up in the same `contextId` resumes the same Hermes
   session (`--resume`); the agent answers "3".
5. **cancel** — `tasks/cancel` kills the running `hermes chat` child; the task lands
   on `TASK_STATE_CANCELED`.

```text

=== A2A over NATS — cross-adapter live mesh: Hermes ↔ OpenClaw (nats://nats.my:4222) ===

== 1. start one Hermes adapter and one OpenClaw adapter ==

== 2. discovery (durable JetStream index — instant) ==
    [openclaw-a2a] oc-reviewer → openclaw:reviewer
    [openclaw-a2a] card: Reviewer (OpenClaw)
    [openclaw-a2a] skills: review
    [openclaw-a2a] broker: nats://nats.my:4222
    [openclaw-a2a] durable: JetStream discovery index + task snapshots
    [openclaw-a2a] ctrl-c to withdraw
    [openclaw-a2a] verbose: each task logs its session key, duration and state
    [hermes-a2a] hermes-researcher → hermes chat
    [hermes-a2a] card: Researcher (Hermes)
    [hermes-a2a] skills: research
    [hermes-a2a] broker: nats://nats.my:4222
    [hermes-a2a] durable: JetStream discovery index + task snapshots
    [hermes-a2a] ctrl-c to withdraw
    [hermes-a2a] verbose: each task logs its hermes session, duration and state
  live agents on the bus: Reviewer (OpenClaw), Researcher (Hermes)
  Researcher (Hermes) → skills: research
  Reviewer (OpenClaw) → skills: review

== 3. streaming research task to hermes-researcher ==
  [status] TASK_STATE_WORKING
    [hermes-a2a] 2026-12-20T14:35:35.740Z task 58372dc2-51c2-4c2c-930e-1b572dc94616: hermes session=(new)
  [status] TASK_STATE_WORKING — running hermes agent…
    [hermes-a2a] 2026-12-20T14:35:41.708Z task 58372dc2-51c2-4c2c-930e-1b572dc94616: completed in 5228ms (750 chars)
  [artifact] hermes-reply: 750 chars
  [status] TASK_STATE_COMPLETED — - **An open protocol by Google (launched April 2025, now under the Linux Foundation)** for
  final state: TASK_STATE_COMPLETED
  reply:
    - **An open protocol by Google (launched April 2025, now under the Linux Foundation)** for interoperability between independent AI agents — letting agents on different frameworks and vendors discover each other and collaborate, regardless of who built them.
    
    - **Agent-as-a-server model**: each agent publishes an Agent Card (JSON at `/.well-known/agent.json`) describing its identity, skills, endpoints and auth; communication uses JSON-RPC/HTTP(S) with long-running tasks, artifacts, and streaming updates (SSE).
    
    - **It complements MCP, not replaces it**: MCP connects an agent to tools and data; A2A connects agents to other agents as opaque peers — one agent delegates a task to another without needing access to its internals, memory, or tools.

== 4. hand the Hermes research to the OpenClaw reviewer (sync send) ==
    [openclaw-a2a] 2026-12-20T14:35:41.713Z task 2887bc5a-974d-4b22-a388-e74d4682dc0b: openclaw:reviewer session=agent:reviewer:a2a-848a9f9b-1d7d-4261-a5af-f79d1b6d36ca
    [openclaw-a2a] 2026-12-20T14:36:34.426Z task 2887bc5a-974d-4b22-a388-e74d4682dc0b: completed in 48617ms (3620 chars)
  reviewer says (TASK_STATE_COMPLETED):
    **Verdict:** Bullets 1 and 3 are accurate. **Bullet 2 should not be published as written** — it describes the pre-0.3 Agent Card path and only one of the current standard protocol bindings.
    
    ### Findings
    
    1. **Must fix — Bullet 2: Agent Card path is outdated**
    
       - **Current text:** `/.well-known/agent.json`
       - **Issue:** The current A2A 1.0 specification uses `https://{server_domain}/.well-known/agent-card.json` for public discovery. The `agent.json` path is from older v0.2-era material.
       - **Evidence:** A2A 1.0 spec, §8.2 and §14.3: [a2a-protocol.org/latest/specification](https://a2a-protocol.org/latest/specification/)
       - **Repair:** Replace the path with `/.well-known/agent-card.json`. If historical context matters, say: “early versions used `/.well-known/agent.json`; the current spec uses `/.well-known/agent-card.json`.”
    
    2. **Should fix — Bullet 2: transport description is incomplete**
    
       - **Current text:** “communication uses JSON-RPC/HTTP(S) ... streaming updates (SSE).”
       - **Issue:** JSON-RPC over HTTP(S) with SSE is the JSON-RPC binding, not the whole protocol. The current spec defines three standard bindings: **JSON-RPC 2.0 over HTTP(S)**, **gRPC over HTTP/2**, and **HTTP+JSON/REST**. SSE is used for streaming in the JSON-RPC and HTTP+JSON bindings; gRPC uses native streaming.
       - **Repair:** Either scope the sentence explicitly—“in its JSON-RPC binding, communication uses JSON-RPC 2.0 over HTTP(S) with SSE streaming”—or describe the bindings as above.
    
       Suggested replacement for the bullet:
    
       > **Agent-as-a-server model**: an A2A server publishes a public Agent Card (JSON, normally at `https://{domain}/.well-known/agent-card.json`) describing its identity, capabilities, skills, interfaces/endpoints, and authentication requirements. A2A defines JSON-RPC 2.0 over HTTP(S), gRPC, and HTTP+JSON/REST bindings; tasks can be long-running and produce artifacts and streaming updates (SSE for HTTP bindings, native streaming for gRPC).
    
    3. **Minor precision — Bullet 2: “each agent publishes an Agent Card” is too broad**
    
       - **Issue:** A2A is client/server: **A2A servers** (remote agents accepting tasks) must make an Agent Card available; client-only agents consume cards. Public agents typically expose it at the well-known URI, while registries and direct configuration are alternatives.
       - **Repair:** Write “an A2A server/remote agent publishes…” or “a publicly discoverable agent publishes…”.
    
    4. **Accurate — Bullet 1**
    
       - Google announced A2A on **April 9, 2025** ([Google Developers Blog](https://developers.googleblog.com/en/a2a-a-new-era-of-agent-interoperability/)).
       - The Linux Foundation announced the A2A project on **June 23, 2025** ([Linux Foundation](https://www.linuxfoundation.org/press/linux-foundation-launches-the-agent2agent-protocol-project-to-enable-secure-intelligent-communication-between-ai-agents)).
       - Optional wording improvement: “originated by Google” instead of “by Google,” since the Linux Foundation now hosts it.
    
    5. **Accurate — Bullet 3**
    
       - Matches the spec’s stated goal: agents collaborate “without needing access to each other’s internal state, memory, or tools.”
       - The “complements MCP, not replaces it” framing is also accurate. MCP is tool/data connectivity; A2A is agent-to-agent task delegation.
    
    **Completeness:** The three bullets cover origin/governance, architecture/discovery/transport/task model, and the MCP relationship. After correcting Bullet 2, the set is complete for a short overview. I checked the official 1.0.0 specification and primary announcements; I did not test any implementation.

== 5. follow-up in the SAME context → same Hermes session (--resume) ==
    [hermes-a2a] 2026-12-20T14:36:34.430Z task ee64ff4d-f8a5-467a-9ba2-0f7a11efb06e: hermes session=local-a355e5667dd39541d16ccda35abd31c3368cea3155c77b5a758089b4c8bda3e8 (context ad26adff-de67-4e3f-97ea-92371f589ed5)
    [hermes-a2a] 2026-12-20T14:36:36.521Z task ee64ff4d-f8a5-467a-9ba2-0f7a11efb06e: completed in 1418ms (1 chars)
  researcher: 3
  (task ee64ff4d… reuses context ad26adff…)

== 6. cancel a long task on the Hermes adapter ==
    [hermes-a2a] 2026-12-20T14:36:36.526Z task 51f8dc50-1eda-4096-a018-42b70d706b9d: hermes session=(new)
    [hermes-a2a] 2026-12-20T14:36:39.036Z task 51f8dc50-1eda-4096-a018-42b70d706b9d: canceled by client request
  task 51f8dc50… after tasks/cancel: TASK_STATE_CANCELED

done.
    [hermes-a2a] withdrawing hermes-researcher…
    [openclaw-a2a] withdrawing oc-reviewer…
```
