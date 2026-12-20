# A2A_OverNATS — Agent2Agent (A2A) protocol over NATS

[![A2A](https://img.shields.io/badge/A2A-1.0.0-blue)](https://a2a-protocol.org/latest/)
[![binding](https://img.shields.io/badge/binding-nats%2Fv1-4c8)](https://github.com/a2a-overnats/bindings/nats/v1)
[![test](https://img.shields.io/badge/tests-binding%2028%20%C2%B7%20openclaw%2023%20%C2%B7%20hermes%2022-brightgreen)](#tests)

Run the **Agent2Agent (A2A) protocol v1.0** over **NATS** as a custom protocol binding —
so agents discover each other, trade tasks, stream progress, and cancel work **without
exposing a single HTTP port**. Ships as a low-level binding package, a turnkey integration
client ("add A2A to any Node/TS agent in ~10 lines"), and adapters that put a **real
OpenClaw agent** or a **real Hermes Agent** on the bus unchanged.

- Spec: [A2A v1.0.0](https://a2a-protocol.org/latest/specification/) (Linux Foundation / AAIF)
- Binding declaration: `AgentCard.supportedInterfaces[].protocolBinding = https://github.com/a2a-overnats/bindings/nats/v1`
- Wire compatibility: A2A objects travel **verbatim as ProtoJSON** (`lf.a2a.v1`) — camelCase
  fields, `TASK_STATE_*` string enums, ISO-8601 UTC timestamps — identical to the standard
  JSON-RPC/HTTP bindings, so an HTTP shim can interop with the rest of the ecosystem.

## Why a NATS binding

| HTTP-first A2A | A2A over NATS |
| --- | --- |
| every agent exposes an endpoint (ports, TLS, ingress) | agents are **outbound dialers** — nothing to expose |
| discovery = static AgentCard URL | **dynamic discovery**: adverts + 15 s heartbeats + card request/reply |
| push notifications = client webhooks | **bus subscriptions** — no webhook plumbing |
| durability/glue is DIY | JetStream-ready (planned), broker handles queueing |

The binding implements the spec's [custom protocol bindings](https://a2a-protocol.org/latest/topics/custom-protocol-bindings/)
requirements: all core operations, ProtoJSON data model, consistent error semantics,
ordered streaming with explicit completion, documented limitations.

## Packages

| Package | Purpose |
| --- | --- |
| [`packages/a2a-nats-binding`](packages/a2a-nats-binding) | Wire contract (subjects, headers, envelopes, ProtoJSON types), `A2ANatsAgent` (server), `A2ANatsClient` (client). |
| [`packages/a2a-nats-client`](packages/a2a-nats-client) | Vendor integration layer: `serveAgent()` + `connectA2A()` + helpers. |
| [`packages/a2a-openclaw-adapter`](packages/a2a-openclaw-adapter) | Turn a real OpenClaw agent into an A2A agent: `serveOpenClawAgent()` and the `openclaw-a2a-agent` CLI. |
| [`packages/a2a-hermes-adapter`](packages/a2a-hermes-adapter) | Turn a real Hermes Agent into an A2A agent: `serveHermesAgent()` and the `hermes-a2a-agent` CLI. |
| [`examples/`](examples) | Runnable two-agent exchange + captured transcripts. |

## Quick start

```bash
pnpm install
pnpm -r build

# real OpenClaw agents on the mesh (two adapter processes + orchestrator)
node examples/openclaw-mesh.mjs

# cross-adapter mesh: a real Hermes agent and a real OpenClaw agent trading tasks
node examples/hermes-mesh.mjs

# two-agent demo (discovery → streaming → handoff → follow-up → cancel)
node examples/two-openclaw-agents.mjs

# reference echo agent + demo
pnpm echo-agent   # terminal 1
pnpm demo         # terminal 2
```

Broker: `nats://nats.my:4222` by default — override with `NATS_URL`.

## Example — two OpenClaw-style sessions exchanging messages

Two agents wrapped with `serveAgent()` — a slow **librarian** (streams research
progress + artifacts, cooperatively cancellable) and a fast **summarizer** — plus a
plain orchestrator client. Verified transcript from a live run against `nats.my`:

```text
agents online:
   claw-librarian (OpenClaw session)
   claw-summarizer (OpenClaw session)

== 1. discovery ==
librarian card: claw-librarian (OpenClaw session) — skills: research

== 2. streaming send to librarian ==
  [status] TASK_STATE_WORKING
  [status] TASK_STATE_WORKING
  [artifact+new] source-1: spec section about the A2A protocol
  [status] TASK_STATE_WORKING
  [artifact+append] source-2: tutorial about the A2A protocol
  [status] TASK_STATE_COMPLETED

== 3. hand artifacts to summarizer (sync send) ==
  summarizer: TL;DR: please summarize: source-1: spec section about the A2A protocol | source-2: tutorial about the A2A protocol |

== 4. follow-up: NEW task in the SAME context (A2A task immutability) ==
  summarizer (follow-up): TL;DR: make it shorter
  new task fc99569e-… shares context 9966903b-… with 27346f31-…

== 5. fire-and-forget to librarian, then cancel ==
  librarian task state after cancel: TASK_STATE_WORKING

done.
```

What each step exercises: (1) card request/reply discovery, (2) `message/stream` —
initial task snapshot, WORKING updates, artifact chunks with `append`/`lastChunk`,
terminal close, (3) `message/send` resolving at terminal state with the final text in
`status.message`, (4) task immutability — refinements are new tasks sharing a
`contextId`, (5) `returnImmediately` + cooperative `tasks/cancel`.

The orchestrator code that produced it (`examples/two-openclaw-agents.mjs`):

```ts
// Agent side — wrap any handler:
const librarian = await serveAgent(
  { agentId: "claw-librarian", name: "claw-librarian (OpenClaw session)", skills: [...] },
  async (ctx) => {
    await ctx.working("planning research…");
    await ctx.artifact("sources", [{ text: "source-1: …" }], { lastChunk: false });
    await ctx.artifact("sources", [{ text: "source-2: …" }], { append: true, lastChunk: true });
    await ctx.complete(`research on "${topic}" finished`);
  },
);

// Orchestrator side — discovery, streaming, handoff:
const card = await client.getAgentCard("claw-librarian");
for await (const ev of client.sendMessageStream("claw-librarian", "the A2A protocol")) {
  if (ev.kind === "artifact_update") console.log("artifact:", ev.artifactUpdate?.artifact);
}
await client.sendMessage("claw-summarizer", "please summarize: …");
await client.cancelTask("claw-librarian", longTask.id);   // cooperative
```

Full transcript with commentary: [`examples/TRANSCRIPT.md`](examples/TRANSCRIPT.md).

## Integrate your agent (the "least effort" path)

```ts
import { serveAgent, connectA2A, textOf } from "a2a-nats-client";

// Expose your agent:
const served = await serveAgent(
  {
    agentId: "my-agent",
    name: "My Agent",
    description: "does the thing",
    skills: [{ id: "thing", name: "Do the thing", description: "…", tags: ["work"] }],
  },
  async (ctx) => {
    const input = textOf(ctx.message.parts);
    await ctx.working("thinking…");
    await ctx.complete(`result for ${input}`);        // → status.message
    // or: await ctx.artifact(id, parts, { lastChunk: true })  // → artifacts
  },
);

// Call other agents:
const client = await connectA2A();
const { task } = await client.sendMessage("other-agent", "hi");
const card  = await client.getAgentCard("other-agent");
const peers = await client.listLiveAgents();       // scan advertise broadcasts
await client.close();                              // (also stops nothing on the server side)
await served.stop();
```

### `TaskContext` API (handler side)

| Method | Effect |
| --- | --- |
| `ctx.working(text?)` | publish a `TASK_STATE_WORKING` status update |
| `ctx.artifact(id, parts, {append?, lastChunk?})` | stream an artifact chunk (accumulated into the task) |
| `ctx.complete(message?, artifacts?)` | terminate as `COMPLETED` |
| `ctx.fail(message)` | terminate as `FAILED` |
| `ctx.cancelRequested()` | cooperative-cancel checkpoint for long handlers |
| `ctx.task` / `ctx.message` | read-only task state and the user's message |

A handler may simply **return** `Part[]` — the agent wraps it as an artifact and completes.

## Put a real OpenClaw agent on the mesh

`a2a-openclaw-adapter` runs one `openclaw agent --json` turn per A2A task. No gateway
API is assumed — the CLI flags come from `openclaw agent --help` (2026.12.14).

```bash
# expose the "researcher" agent as a2a agent "oc-researcher"
node packages/a2a-openclaw-adapter/dist/cli.js \
  --openclaw-agent researcher \
  --agent-id oc-researcher \
  --model bifrost/deepseek/deepseek-flash \
  --skill research:Answer a research question in 3 short bullets with sources \
  --timeout-sec 180 --verbose
```

…then any mesh client calls it like a native A2A agent:

```ts
import { connectA2A } from "a2a-nats-client";
const client = await connectA2A();
const { task } = await client.sendMessage("oc-researcher", "what is the A2A protocol?");
```

Programmatic form (embed in an existing Node process):

```ts
import { serveOpenClawAgent } from "a2a-openclaw-adapter";
await serveOpenClawAgent({ agentId: "oc-reviewer", openclawAgent: "reviewer", model: "…" });
```

**Context mapping:** an A2A `contextId` becomes the OpenClaw session key
`agent:<openclawAgent>:a2a-<contextId>`. A2A tasks are immutable, so a refinement is a
new task in the same context — this mapping is what lets the OpenClaw agent remember
the earlier turn. Verified in
[`examples/OPENCLAW_MESH_TRANSCRIPT.md`](examples/OPENCLAW_MESH_TRANSCRIPT.md): a
follow-up in one context came back with *"Three bullets."*

**Cancel:** `tasks/cancel` is detected by the handler poll (default 250 ms), the CLI
child is killed, and the task lands on `TASK_STATE_CANCELED`.

## Put a real Hermes Agent on the mesh

`a2a-hermes-adapter` mirrors the OpenClaw adapter for [Hermes Agent](https://hermes-agent.nousresearch.com/docs):
one `hermes chat` turn per A2A task. The CLI flags are verified against
`hermes chat --help` plus live probes (2026-12-20) — `--query-file -` (prompt on
stdin), `--format stream-json` (JSONL events), `--resume <session_id>`, `--model`,
`--max-turns`, `--source tool`.

```bash
# expose the local Hermes agent as a2a agent "hermes-researcher"
node packages/a2a-hermes-adapter/dist/cli.js \
  --agent-id hermes-researcher \
  --name "Researcher (Hermes)" \
  --skill research:Answer a research question in 3 short bullets with sources \
  --max-turns 6 --timeout-sec 240 --durable --verbose
```

```ts
import { serveHermesAgent } from "a2a-hermes-adapter";
await serveHermesAgent({ agentId: "hermes-researcher", maxTurns: 6 });
```

**Context mapping:** an A2A `contextId` is mapped onto a Hermes session. Hermes
session ids are opaque and minted by the CLI (unlike OpenClaw's deterministic
session keys), so the adapter keeps an in-memory `contextId → sessionId` map:
the first task in a context starts a fresh session, follow-ups `--resume` it.
Limitation: continuity lives inside the adapter process — a restart starts fresh
sessions for old contexts.

**Failure parsing:** on gateway/provider errors the `hermes chat` process can
still exit 0 while its result event carries `exit_code: 2` plus an `error`
string; the adapter treats that as a task failure. `--run-budget` is rejected by
some gateway providers, so per-turn deadlines are enforced by the adapter's
watchdog (`--timeout-sec`), which also powers `tasks/cancel` (kills the CLI
child).

Both adapters share the turn-process plumbing (spawn, stdin prompt, watchdog,
kill, failure taxonomy) via `startCliTurn` in `a2a-nats-client`.

**Cancel:** same as OpenClaw — `tasks/cancel` is detected by the handler poll
(default 250 ms), the CLI child is killed, and the task lands on
`TASK_STATE_CANCELED`.

A live Hermes ↔ OpenClaw run (research → cross-adapter review → context memory →
cancel) is captured in [`examples/HERMES_MESH_TRANSCRIPT.md`](examples/HERMES_MESH_TRANSCRIPT.md).

## Wire contract (summary)

```
a2a.v1.agent.<id>                     request/reply entrypoint (op in X-A2A-Op header)
a2a.v1.agent.<id>.events              task lifecycle broadcast
a2a.v1.agent.<id>.task.<tid>.ctl      cooperative cancel control
a2a.v1.discovery.advertise            AgentCard adverts (15 s heartbeat)
a2a.v1.discovery.card.<id>            card request/reply
_a2a.stream.<correlation-id>          streaming reply inbox (message/stream)
KV A2A_V1_DISCOVERY                   durable-mode discovery index (per-agent {card, ts})
KV A2A_V1_TASKS_<id>                  durable-mode task snapshots (per-task full Task)
```

Body = one `PubMsg` (request/response) or `PubEvent` (stream) envelope per NATS message;
`payload` holds the A2A object verbatim (ProtoJSON); binding metadata (op, correlation id,
task routing, publisher) travels in NATS headers (`X-A2A-Op`, `X-A2A-Correlation-Id`,
`X-A2A-Task-Id`, `X-A2A-Binding`, …). Ops: `message/send`, `message/stream`,
`tasks/get`, `tasks/list`, `tasks/cancel`, `agent/getCard`.

Error mapping: agents reply with `{ code, message, task? }` inside the envelope
(`TASK_NOT_FOUND`, `TASK_NOT_CANCELABLE`, `UNSUPPORTED_OPERATION`,
`CONTENT_TYPE_NOT_SUPPORTED`, `INVALID_REQUEST`, `INTERNAL_ERROR`); clients surface them
as `A2AOperationError`. No-responder / request timeouts surface as `A2ATimeoutError`.

## Durable mode (JetStream)

`durable: true` adds two JetStream KV buckets on top of the core binding — the broker
must have JetStream enabled (KV needs NATS ≥ 2.6.2; `nats -js`):

| Bucket | Key | Value | TTL |
| --- | --- | --- | --- |
| `A2A_V1_DISCOVERY` | agent id | `{ card, ts }`, refreshed every heartbeat | 90 s |
| `A2A_V1_TASKS_<agent-id>` | task id | full Task snapshot, written on every mutation | 24 h (configurable) |

```ts
const agent = await serveAgent({ agentId: "worker", durable: true, /* … */ }, handler);
```

What you get:

- **Instant discovery.** `client.listLiveAgents()` reads the index and returns at once
  instead of waiting out a heartbeat window (it still falls back to the advert scan when
  no durable agent has indexed yet; force it with `listLiveAgents(ms, { index: false })`).
  `client.listIndexedAgents()` is the raw index read, filtering entries older than
  `OFFLINE_AFTER_MS` (45 s).
- **Crash/restart survival.** On start the agent restores its tasks from the bucket, so
  `tasks/get`, `tasks/list` and the terminal-state guard keep working across restarts.
- **Clean withdraw.** `stop()` deletes the agent's index entry; a crash leaves a row that
  expires via TTL and is filtered by staleness meanwhile.

What it deliberately does **not** do (v0.1): a running handler does not resume after a
restart — the restored task keeps its last state (`WORKING`/`SUBMITTED`) until the client
re-sends with the same `taskId` (which appends to history and re-runs the handler). JetStream
writes are best-effort (`onDurableError` hook); if the broker rejects them, core request/reply
keeps working. Mixed durable + non-durable meshes: the index fast path only sees durable
agents, so list with `{ index: false }` or make all agents durable.

## Tests

```bash
pnpm test                                        # unit (no broker needed)
A2A_E2E=1 pnpm --filter a2a-nats-binding test    # e2e against a live broker
A2A_E2E=1 pnpm --filter a2a-openclaw-adapter test
A2A_E2E=1 pnpm --filter a2a-hermes-adapter test
bash scripts/run-e2e.sh                          # binding e2e against the live broker
```

Without a working `pnpm` (corepack wants the network for its pinned version), the same
suites run straight from the installed `node_modules`:

```bash
cd packages/a2a-nats-binding && ./node_modules/.bin/tsc -p tsconfig.json
node --test dist/test/contract.test.js                 # unit
A2A_E2E=1 node --test dist/test/e2e.test.js dist/test/durable.test.js
cd packages/a2a-openclaw-adapter && ./node_modules/.bin/tsc -p tsconfig.json
node --test dist/test/openclaw.test.js                 # unit, no broker
A2A_E2E=1 node --test dist/test/mesh.test.js           # needs a broker
```

Current status (2026-12-20): binding **28/28** (unit + e2e + durable + request-queue),
OpenClaw adapter **23/23**, Hermes adapter **22/22** (15 unit + 7 mesh e2e), all green
against `nats://nats.my:4222` (NATS 2.15.4, JetStream on). The adapters' e2e tests use a
**fake** CLI binary, so no model calls happen in CI; the live-model path is covered by
`examples/openclaw-mesh.mjs` and `examples/hermes-mesh.mjs`.

The binding covers discovery, send, stream, tasks/get, tasks/list, cancel semantics,
unknown-agent timeout, terminal-state guard, handler-return artifact wrapping, and durable
mode (index discovery, staleness filter, concurrent-agent indexing, task survival across
restart, clean withdraw). The adapter covers CLI argv construction, both observed OpenClaw
envelopes, prompt flattening, session mapping, spawn/exit/timeout/kill failures, and the
mesh-facing behaviour (discovery, send, stream, context continuity, cancel, durable
pass-through, empty message).

## Known limitations (v0.1)

- Task state is in-memory unless `durable: true` (JetStream KV snapshots + discovery
  index — see [Durable mode](#durable-mode-jetstream)); even then a **running handler does
  not resume** after a process restart — the task is readable and can be re-driven with the
  same `taskId`, but nothing replays it automatically (no per-agent request stream / DLQ yet).
- `tasks/list` pagination is a stub (no page-token walk yet).
- No wire auth yet (NKeys/JWT planned; assume broker-side auth for now).
- Subject prefix fixed to `a2a.v1`.
- Cancel is cooperative — observed between handler awaits, not pre-emptive.
- `sendMessageStream` returns on the terminal status update; the final task snapshot
  published after it is not consumed (read `tasks/get` for the authoritative task).

OpenClaw adapter (v0.1):

- One OpenClaw turn per task: progress is coarse (a single WORKING update), because the
  CLI returns the assistant text only when the turn finishes.
- `tasks/cancel` kills the CLI child. Probed on OpenClaw 2026.12.14: killing the child
  does abort the gateway-side run — no further session writes for 60 s after cancel, the
  canceled run's prompt never lands in session history, and later turns on the same
  session key run normally. There is still no verified headless *gateway-side* interrupt,
  so treat "aborted" as observed behaviour, not API.
- With `--durable` a task's snapshot survives the adapter process (restart-restores
  `tasks/get`/`tasks/list`; in-flight turns still need re-sending, same as the binding).
- File parts (`url` / `raw`) are referenced in the prompt, not fetched and attached.
- Every turn uses the adapter's `--model`; per-task model selection is not wired.

Hermes adapter (v0.1):

- Same coarse progress / cancel / file-part limits as the OpenClaw adapter (one
  `hermes chat` turn per task).
- Context → session continuity is in-memory (`contextId → Hermes session id`): an
  adapter restart loses the mapping and later tasks in old contexts start fresh
  sessions (Hermes session ids are CLI-minted, nothing deterministic to rebuild from).
- Per-turn deadlines use the adapter watchdog only: `--run-budget` is rejected by some
  gateway providers (verified live), so no CLI-side deadline is assumed.
- Every turn uses the adapter's `--model`; per-task model selection is not wired.

## Layout

```
packages/a2a-nats-binding/src/
  contract.ts   subjects, headers, envelopes, op names, state helpers
  types.ts      ProtoJSON-compatible A2A v1.0 types
  agent.ts      A2ANatsAgent — server side
  client.ts     A2ANatsClient — client side
  errors.ts     A2AOperationError / A2ATimeoutError / A2AProtocolError
  test/         unit + live e2e
packages/a2a-nats-client/src/
  index.ts      serveAgent / connectA2A / textOf
  demo.ts       echo-agent end-to-end demo
  agents/echo-agent.ts  reference agent
packages/a2a-openclaw-adapter/src/
  openclaw.ts   CLI turn runner (argv, envelope parsing) on shared startCliTurn
  agent.ts      serveOpenClawAgent — A2A handler ↔ one OpenClaw turn
  cli.ts        openclaw-a2a-agent binary
  test/         unit (fake CLI) + mesh e2e (fake CLI, live broker)
packages/a2a-hermes-adapter/src/
  hermes.ts     CLI turn runner (argv, stream-json parsing) on shared startCliTurn
  agent.ts      serveHermesAgent — A2A handler ↔ one hermes chat turn
  cli.ts        hermes-a2a-agent binary
  test/         unit (fake CLI) + mesh e2e (fake CLI, live broker)
packages/a2a-nats-client/src/
  cli-turn.ts   shared CLI-process plumbing (spawn/stdin/watchdog/kill) for adapters
examples/
  two-openclaw-agents.mjs  two-agent exchange (this README's transcript)
  openclaw-mesh.mjs        two REAL OpenClaw agents over the mesh
  hermes-mesh.mjs          REAL Hermes agent ↔ REAL OpenClaw agent over the mesh
  TRANSCRIPT.md            captured run + commentary
  OPENCLAW_MESH_TRANSCRIPT.md  live OpenClaw run + what it proves
  HERMES_MESH_TRANSCRIPT.md    live cross-adapter run + what it proves
```

## License

MIT — see [LICENSE](./LICENSE).
