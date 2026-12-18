/**
 * Mesh test: the OpenClaw adapter serving a real A2A agent on a live broker.
 * The "OpenClaw" side is a fake binary, so no model calls happen here.
 * Runs only when A2A_E2E=1 is set (keeps `pnpm test` broker-independent).
 */
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { A2ANatsClient } from "a2a-nats-binding";
import type { SendMessageResult, ServedAgent } from "a2a-nats-client";
import { serveOpenClawAgent } from "../agent.js";

const NATS_URL = process.env.NATS_URL ?? "nats://nats.my:4222";
const RUN_E2E = process.env.A2A_E2E === "1";
const d = RUN_E2E ? describe : describe.skip;

const AGENT_ID = "oc-adapter-test";

/** Fake openclaw CLI: echoes the prompt plus the session key it was given. */
function writeFakeCli(): string {
  const dir = mkdtempSync(join(tmpdir(), "a2a-oc-mesh-"));
  const path = join(dir, "openclaw");
  writeFileSync(
    path,
    `#!/usr/bin/env node
let input = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (c) => (input += c));
process.stdin.on("end", async () => {
  const prompt = input.trim();
  const at = process.argv.indexOf("--session-key");
  const sessionKey = at === -1 ? "" : process.argv[at + 1];
  if (prompt.includes("slow")) await new Promise((r) => setTimeout(r, 5000));
  const reply = prompt ? \`OC:\${prompt}|\${sessionKey}\` : "OC:(empty)";
  console.log(JSON.stringify({ status: "ok", summary: "completed", result: { payloads: [{ text: reply }], meta: { durationMs: 1, agentMeta: { sessionId: "sess-1", sessionKey, model: "fake/model" } } } }));
});
`,
  );
  chmodSync(path, 0o755);
  return path;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

d("openclaw adapter on a live broker", () => {
  let served: ServedAgent;
  let client: A2ANatsClient;
  let bin: string;

  before(async () => {
    bin = writeFakeCli();
    served = await serveOpenClawAgent({
      agentId: AGENT_ID,
      openclawAgent: "fake",
      description: "adapter mesh test agent",
      skills: [{ id: "chat", name: "Chat", description: "Anything", tags: ["test"] }],
      bin,
      cancelPollMs: 50,
      natsUrl: NATS_URL,
    });
    client = await A2ANatsClient.connect(NATS_URL, { clientId: "adapter-mesh-client" });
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
    assert.equal(task?.status.message?.parts[0]?.text, `OC:hello mesh|agent:fake:a2a-${task?.contextId}`);
    const ids = (task?.artifacts ?? []).map((a) => a.artifactId);
    assert.deepEqual(ids.sort(), ["openclaw-reply", "openclaw-run"]);
    const meta = JSON.parse(task?.artifacts?.find((a) => a.artifactId === "openclaw-run")?.parts[0]?.text ?? "{}");
    assert.equal(meta.sessionId, "sess-1");
    assert.equal(meta.model, "fake/model");
  });

  it("follow-up tasks in one context reuse the same OpenClaw session", async () => {
    const first = await client.sendMessage(AGENT_ID, "first turn");
    const contextId = first.task?.contextId;
    const second = await client.sendMessage(AGENT_ID, "second turn", { contextId });
    const key = (value: SendMessageResult): string =>
      (value.task?.status.message?.parts ?? [])[0]?.text?.split("|")[1] ?? "";
    assert.notEqual(key(first), "");
    assert.equal(key(first), key(second));
    assert.match(key(first), /^agent:fake:a2a-/);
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

// Durable pass-through: serveOpenClawAgent → serveAgent → A2ANatsAgent must
// land the agent in the JetStream discovery index and persist its tasks.
const DURABLE_ID = "oc-adapter-durable";
d("openclaw adapter in durable mode", () => {
  let served: ServedAgent;
  let client: A2ANatsClient;

  after(async () => {
    await served?.stop();
    await client?.close();
    const nc = await (await import("nats")).connect({ servers: [NATS_URL] });
    const jsm = await nc.jetstreamManager();
    await jsm.streams.delete("KV_A2A_V1_TASKS_oc-adapter-durable").catch(() => undefined);
    await nc.close();
  });

  it("is instantly discoverable via the index and persists its task", async () => {
    client = await A2ANatsClient.connect(NATS_URL, { clientId: "adapter-durable-client" });
    served = await serveOpenClawAgent({
      agentId: DURABLE_ID,
      openclawAgent: "fake",
      description: "durable adapter test",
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
      served = await serveOpenClawAgent({
        agentId: DURABLE_ID,
        openclawAgent: "fake",
        description: "durable adapter test",
        bin: writeFakeCli(),
        durable: true,
        natsUrl: NATS_URL,
      });
      const got = await client.getTask(DURABLE_ID, taskId);
      assert.equal(got.status.state, "TASK_STATE_COMPLETED");
      assert.match(got.status.message?.parts[0]?.text ?? "", /^OC:survive restart\|/);
    } finally {
      await served?.stop();
    }
  });
});
