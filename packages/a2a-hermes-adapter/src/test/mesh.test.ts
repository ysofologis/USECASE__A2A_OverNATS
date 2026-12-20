/**
 * Mesh test: the Hermes adapter serving a real A2A agent on a live broker.
 * The "Hermes" side is a fake binary, so no model calls happen here.
 * Runs only when A2A_E2E=1 is set (keeps `pnpm test` broker-independent).
 */
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { A2ANatsClient } from "a2a-nats-binding";
import type { ServedAgent } from "a2a-nats-client";
import { serveHermesAgent } from "../agent.js";

const NATS_URL = process.env.NATS_URL ?? "nats://nats.my:4222";
const RUN_E2E = process.env.A2A_E2E === "1";
const d = RUN_E2E ? describe : describe.skip;

const AGENT_ID = "hermes-adapter-test";

/**
 * Fake hermes CLI: emits `--format stream-json` events. Echoes the prompt, and
 * keeps an in-memory session per --resume id so context continuity is visible:
 * the reply is `HERMES:<prompt>|<session-id>|<turn-count-for-that-session>`.
 */
function writeFakeCli(): string {
  const dir = mkdtempSync(join(tmpdir(), "a2a-hermes-mesh-"));
  const path = join(dir, "hermes");
  // The fake CLI runs as a fresh process per turn; a state file makes its
  // per-session turn counter survive across processes.
  const stateFile = join(dir, "state.json");
  writeFileSync(stateFile, "{}");
  process.env.A2A_FAKE_STATE = stateFile;
  writeFileSync(
    path,
    `#!/usr/bin/env node
let input = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (c) => (input += c));
process.stdin.on("end", async () => {
  const prompt = input.trim();
  const at = process.argv.indexOf("--resume");
  const sessionId = at === -1 ? "local-" + Math.random().toString(36).slice(2, 10) : process.argv[at + 1];
  const stateFile = process.env.A2A_FAKE_STATE;
  let turns = {};
  try { turns = JSON.parse(require("node:fs").readFileSync(stateFile, "utf8")); } catch {}
  globalThis.__turns = turns;
  globalThis.__turns[sessionId] = (globalThis.__turns[sessionId] ?? 0) + 1;
  require("node:fs").writeFileSync(stateFile, JSON.stringify(globalThis.__turns));
  if (prompt.includes("slow")) await new Promise((r) => setTimeout(r, 5000));
  const reply = prompt ? \`HERMES:\${prompt}|\${sessionId}|\${globalThis.__turns[sessionId]}\` : "HERMES:(empty)";
  console.log(JSON.stringify({ type: "system", subtype: "init", model: "", session_id: "" }));
  console.log(JSON.stringify({ type: "text", text: reply }));
  console.log(JSON.stringify({ type: "result", session_id: sessionId, exit_code: 0, text: reply, tokens: { input: 1, output: 1, total: 2 }, duration_ms: 1 }));
});
`,
  );
  chmodSync(path, 0o755);
  return path;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

d("hermes adapter on a live broker", () => {
  let served: ServedAgent;
  let client: A2ANatsClient;
  let bin: string;

  before(async () => {
    bin = writeFakeCli();
    served = await serveHermesAgent({
      agentId: AGENT_ID,
      description: "hermes adapter mesh test agent",
      skills: [{ id: "chat", name: "Chat", description: "Anything", tags: ["test"] }],
      bin,
      cancelPollMs: 50,
      natsUrl: NATS_URL,
    });
    client = await A2ANatsClient.connect(NATS_URL, { clientId: "hermes-mesh-client" });
  });

  after(async () => {
    await client?.close();
    await served?.stop();
  });

  it("advertises an Agent Card with its skills", async () => {
    const card = await client.getAgentCard(AGENT_ID);
    assert.equal(card.name, served.card.name);
    assert.deepEqual(card.skills.map((s) => s.id), ["chat"]);
    assert.ok(card.supportedInterfaces?.some((i) => i.protocolBinding.endsWith("/nats/v1")));
  });

  it("message/send runs a turn and completes with reply + metadata artifacts", async () => {
    const { task } = await client.sendMessage(AGENT_ID, "hello mesh");
    assert.equal(task?.status.state, "TASK_STATE_COMPLETED");
    assert.match(task?.status.message?.parts[0]?.text ?? "", /^HERMES:hello mesh\|local-\w+\|1$/);
    const ids = (task?.artifacts ?? []).map((a) => a.artifactId);
    assert.deepEqual(ids.sort(), ["hermes-reply", "hermes-run"]);
    const meta = JSON.parse(task?.artifacts?.find((a) => a.artifactId === "hermes-run")?.parts[0]?.text ?? "{}");
    assert.match(meta.sessionId ?? "", /^local-\w+$/);
    assert.equal(meta.tokens.total, 2);
  });

  it("follow-up tasks in one context resume the same Hermes session", async () => {
    const first = await client.sendMessage(AGENT_ID, "first turn");
    const contextId = first.task?.contextId;
    const second = await client.sendMessage(AGENT_ID, "second turn", { contextId });
    const sid = (v: { task?: { status?: { message?: { parts?: { text?: string }[] } } } }): string => {
      const text = v.task?.status?.message?.parts?.[0]?.text ?? "";
      // HERMES:<prompt>|<sessionId>|<turnCount>
      return text.split("|")[1] ?? "";
    };
    const firstId = sid(first);
    assert.match(firstId, /^local-/);
    assert.equal(sid(second), firstId);
    // and the fake CLI counted two turns on that session
    const count = (second.task?.status.message?.parts[0]?.text ?? "").split("|")[2];
    assert.equal(count, "2");
  });

  it("message/stream emits a WORKING update before the terminal state", async () => {
    const states: string[] = [];
    for await (const ev of client.sendMessageStream(AGENT_ID, "stream me")) {
      if (ev.kind === "status_update") states.push(ev.statusUpdate?.status.state ?? "");
    }
    assert.ok(states.includes("TASK_STATE_WORKING"), `states seen: ${states.join(",")}`);
    assert.equal(states.at(-1), "TASK_STATE_COMPLETED");
  });

  it("tasks/cancel stops the CLI child and lands on TASK_STATE_CANCELED", async () => {
    const { task } = await client.sendMessage(AGENT_ID, "be slow please", { returnImmediately: true });
    const taskId = task?.id ?? "";
    // cancelTask raises TASK_NOT_CANCELABLE for a terminal task, so returning
    // here already proves the turn was still running.
    const canceled = await client.cancelTask(AGENT_ID, taskId);

    let state: string = canceled.status.state;
    for (let i = 0; i < 40 && state !== "TASK_STATE_CANCELED"; i++) {
      await sleep(100);
      state = (await client.getTask(AGENT_ID, taskId)).status.state;
    }
    assert.equal(state, "TASK_STATE_CANCELED");
  });

  it("a message with no usable parts fails instead of hanging", async () => {
    const { task } = await client.sendMessage(AGENT_ID, "   ");
    assert.equal(task?.status.state, "TASK_STATE_FAILED");
    assert.match(task?.status.message?.parts[0]?.text ?? "", /no usable content/);
  });
});

// Durable pass-through: serveHermesAgent → serveAgent → A2ANatsAgent must land
// the agent in the JetStream discovery index and persist its tasks.
const DURABLE_ID = "hermes-adapter-durable";
d("hermes adapter in durable mode", () => {
  let served: ServedAgent;
  let client: A2ANatsClient;

  after(async () => {
    await served?.stop();
    await client?.close();
    const nc = await (await import("nats")).connect({ servers: [NATS_URL] });
    const jsm = await nc.jetstreamManager();
    await jsm.streams.delete("KV_A2A_V1_TASKS_hermes-adapter-durable").catch(() => undefined);
    await nc.close();
  });

  it("is instantly discoverable via the index and persists its task", async () => {
    client = await A2ANatsClient.connect(NATS_URL, { clientId: "hermes-durable-client" });
    served = await serveHermesAgent({
      agentId: DURABLE_ID,
      description: "durable hermes adapter test",
      bin: writeFakeCli(),
      durable: true,
      natsUrl: NATS_URL,
    });
    try {
      const indexed = await client.listIndexedAgents();
      assert.ok(indexed.some((c) => c.name === served.card.name), "durable adapter should be indexed");

      const { task } = await client.sendMessage(DURABLE_ID, "survive restart");
      const taskId = task?.id!;
      assert.equal(task?.status.state, "TASK_STATE_COMPLETED");

      // restart the served agent (same id) — the task must be readable again
      await served.stop();
      served = await serveHermesAgent({
        agentId: DURABLE_ID,
        description: "durable hermes adapter test",
        bin: writeFakeCli(),
        durable: true,
        natsUrl: NATS_URL,
      });
      const got = await client.getTask(DURABLE_ID, taskId);
      assert.equal(got.status.state, "TASK_STATE_COMPLETED");
      assert.match(got.status.message?.parts[0]?.text ?? "", /^HERMES:survive restart\|/);
    } finally {
      await served?.stop();
    }
  });
});
