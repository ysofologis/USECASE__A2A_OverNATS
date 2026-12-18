/**
 * Durability e2e: JetStream discovery index + task snapshots, against a live
 * broker with JetStream enabled (default nats://nats.my:4222).
 * Gated on A2A_E2E=1 like the main e2e suite.
 */
import { after, before, describe, it } from "node:test";
import assert from "node:assert/strict";
import { A2ANatsAgent, type TaskContext } from "../agent.js";
import { A2ANatsClient } from "../client.js";
import { KV_DISCOVERY_BUCKET, OFFLINE_AFTER_MS, taskBucketFor } from "../contract.js";

const NATS_URL = process.env.NATS_URL ?? "nats://nats.my:4222";
const RUN_E2E = process.env.A2A_E2E === "1";
const d = RUN_E2E ? describe : describe.skip;

// Unique per run so parallel suites/tests never share a task bucket.
const AGENT = `dur-${Date.now().toString(36)}`;
const NAME = "Durable Test Agent";

function makeAgent(): A2ANatsAgent {
  const agent = new A2ANatsAgent({
    agentId: AGENT,
    humanName: NAME,
    description: "durable mode test agent",
    natsUrl: NATS_URL,
    durable: true,
    skills: [{ id: "echo", name: "Echo", description: "Echoes", tags: ["test"] }],
  });
  agent.onTask(async (ctx: TaskContext) => {
    const text = ctx.message.parts.find((p) => "text" in p)?.text ?? "";
    await ctx.complete(`DUR:${text}`);
  });
  return agent;
}

d("durable mode (JetStream index + task snapshots)", () => {
  let client: A2ANatsClient;
  let agent: A2ANatsAgent | undefined;

  before(async () => {
    client = await A2ANatsClient.connect(NATS_URL, { clientId: `dur-client-${Date.now().toString(36)}` });
  });

  after(async () => {
    await agent?.stop().catch(() => undefined);
    await client?.close().catch(() => undefined);
    // remove the per-run task bucket; the shared discovery bucket stays
    // (its rows are per-agent, deleted by stop()/TTL).
    const nc = await (await import("nats")).connect({ servers: [NATS_URL] });
    const jsm = await nc.jetstreamManager();
    await jsm.streams.delete(`KV_${taskBucketFor(AGENT)}`).catch(() => undefined);
    await jsm.streams.delete(`KV_${taskBucketFor(`${AGENT}-peer`)}`).catch(() => undefined);
    await nc.close();
  });

  it("indexes the card and answers instantly from the index", async () => {
    agent = makeAgent();
    await agent.start();

    const indexed = await client.listIndexedAgents();
    const mine = indexed.find((c) => c.name === NAME);
    assert.ok(mine, "expected the durable agent in the index");
    assert.equal(mine?.supportedInterfaces[0]?.protocolBinding.includes("nats"), true);

    // The whole point: no 15 s heartbeat window to wait out.
    const t = Date.now();
    const live = await client.listLiveAgents();
    assert.ok(live.some((c) => c.name === NAME), "listLiveAgents should use the index");
    assert.ok(Date.now() - t < 3000, `index scan took ${Date.now() - t}ms`);
  });

  it("filters stale index entries by heartbeat age", async () => {
    const nc = client.connection!;
    const kv = await nc.jetstream().views.kv(KV_DISCOVERY_BUCKET, { bindOnly: true });
    await kv.put(
      "ghost-agent",
      new TextEncoder().encode(
        JSON.stringify({
          card: {
            name: "Ghost",
            supportedInterfaces: [{ url: "nats://x/a2a.v1.agent.ghost", protocolBinding: "b", protocolVersion: "1.0" }],
          },
          ts: new Date(Date.now() - OFFLINE_AFTER_MS - 10_000).toISOString(),
        }),
      ),
    );
    const indexed = await client.listIndexedAgents();
    assert.ok(!indexed.some((c) => c.name === "Ghost"), "stale entry must be filtered");
    assert.ok(indexed.some((c) => c.name === NAME), "fresh entry must survive");
    await kv.delete("ghost-agent");
  });

  it("indexes MULTIPLE concurrent agents (keys() truncation regression)", async () => {
    const peerId = `${AGENT}-peer`;
    const peer = new A2ANatsAgent({
      agentId: peerId,
      humanName: "Durable Peer Agent",
      description: "second durable agent",
      natsUrl: NATS_URL,
      durable: true,
      skills: [{ id: "echo", name: "Echo", description: "Echoes", tags: ["test"] }],
    });
    peer.onTask(async (ctx: TaskContext) => ctx.complete("peer"));
    await peer.start();
    try {
      const names = (await client.listIndexedAgents()).map((c) => c.name);
      assert.ok(names.includes(NAME), "first agent missing from index");
      assert.ok(names.includes("Durable Peer Agent"), "second concurrent agent missing from index");
    } finally {
      await peer.stop();
    }
  });

  it("task snapshots survive an agent restart (tasks/get, tasks/list, terminal guard)", async () => {
    const res = await client.sendMessage(AGENT, "persist me");
    const taskId = res.task?.id!;
    assert.equal(res.task?.status.state, "TASK_STATE_COMPLETED");

    // Restart: same agent id, fresh process-local state, backed by KV.
    await agent!.stop();
    agent = makeAgent();
    await agent.start();

    const got = await client.getTask(AGENT, taskId);
    assert.equal(got.status.state, "TASK_STATE_COMPLETED", "task must be restored from the bucket");
    const durText = got.status.message?.parts?.[0]?.text ?? got.artifacts?.[0]?.parts?.[0]?.text ?? "";
    assert.equal(durText, "DUR:persist me");

    const listed = await client.listTasks(AGENT, {});
    assert.ok(listed.tasks.some((t) => t.id === taskId), "tasks/list must see restored tasks");

    // Terminal-state guard now works across restarts too.
    await assert.rejects(
      () => client.sendMessage(AGENT, "again", { taskId }),
      (err: Error) => /terminal|UNSUPPORTED_OPERATION/i.test(err.message),
    );
  });

  it("withdraws from the index on clean stop", async () => {
    await agent!.stop();
    agent = undefined;
    const indexed = await client.listIndexedAgents();
    assert.ok(!indexed.some((c) => c.name === NAME), "stop() should delete the index entry");
  });
});
