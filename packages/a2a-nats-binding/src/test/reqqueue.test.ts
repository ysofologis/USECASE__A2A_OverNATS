/**
 * Durable request work-queue e2e: JetStream-backed request stream, redelivery
 * of work published while the agent is down, and the dead-letter queue
 * (list/redrive), against a live broker (default nats://nats.my:4222).
 * Gated on A2A_E2E=1 like the other live suites.
 */
import { after, before, describe, it } from "node:test";
import assert from "node:assert/strict";
import { A2ANatsAgent, type TaskContext } from "../agent.js";
import { A2ANatsClient } from "../client.js";
import { A2ATimeoutError } from "../errors.js";
import { requestStreamFor, taskBucketFor } from "../contract.js";

const NATS_URL = process.env.NATS_URL ?? "nats://nats.my:4222";
const RUN_E2E = process.env.A2A_E2E === "1";
const d = RUN_E2E ? describe : describe.skip;

const AGENT = `req-${Date.now().toString(36)}`;

let handled = 0;

function makeAgent(): A2ANatsAgent {
  const agent = new A2ANatsAgent({
    agentId: AGENT,
    humanName: "Req Queue Test Agent",
    description: "durable request queue test agent",
    natsUrl: NATS_URL,
    durable: true,
    reqMaxDeliver: 2,
    reqAckWaitMs: 5_000,
    skills: [{ id: "echo", name: "Echo", description: "Echoes", tags: ["test"] }],
  });
  agent.onTask(async (ctx: TaskContext) => {
    handled++;
    const text = ctx.message.parts.find((p) => "text" in p)?.text ?? "";
    await ctx.complete(`REQ:${text}`);
  });
  return agent;
}

async function cleanupBroker(): Promise<void> {
  const nc = await (await import("nats")).connect({ servers: [NATS_URL] });
  const jsm = await nc.jetstreamManager();
  await jsm.streams.delete(requestStreamFor(AGENT)).catch(() => undefined);
  await jsm.streams.delete(`KV_${taskBucketFor(AGENT)}`).catch(() => undefined);
  await nc.close();
}

d("durable request work-queue + DLQ", () => {
  let client: A2ANatsClient;
  let agent: A2ANatsAgent | undefined;

  before(async () => {
    await cleanupBroker(); // fresh stream for this run
    client = await A2ANatsClient.connect(NATS_URL, { clientId: `req-client-${Date.now().toString(36)}` });
  });

  after(async () => {
    await agent?.stop().catch(() => undefined);
    await client?.close().catch(() => undefined);
    await cleanupBroker();
  });

  it("round-trips a durable send through the work queue", async () => {
    agent = makeAgent();
    await agent.start();
    const before = handled;
    const reply = await client.sendMessage(AGENT, "one", { durable: true, timeoutMs: 10_000 });
    assert.equal(reply.task?.status.state, "TASK_STATE_COMPLETED");
    assert.equal(handled, before + 1);
  });

  it("processes a request published while the agent was down (redelivery)", async () => {
    await agent!.stop();
    agent = undefined;
    // No consumer is running: the queue holds the message; the client times out.
    await assert.rejects(
      client.sendMessage(AGENT, "queued", { durable: true, timeoutMs: 1_500 }),
      A2ATimeoutError,
    );
    // A new agent instance binds the same durable consumer and drains the queue.
    const before = handled;
    agent = makeAgent();
    await agent.start();
    for (let i = 0; i < 40 && handled === before; i++) {
      await new Promise((r) => setTimeout(r, 250));
    }
    assert.equal(handled, before + 1, "queued request was delivered after restart");
    const stats = await client.queueStats(AGENT);
    assert.equal(stats.pending, 0);
  });

  it("dead-letters a request after reqMaxDeliver dispatch failures", async () => {
    const realOnRpc = Object.getPrototypeOf(agent!).onRpc;
    (agent as unknown as { onRpc: unknown }).onRpc = async () => {
      throw new Error("injected dispatch failure");
    };
    const before = handled;
    await assert.rejects(
      client.sendMessage(AGENT, "poison", { durable: true, timeoutMs: 30_000 }),
      A2ATimeoutError,
    );
    // restore dispatch so the redrive below succeeds
    (agent as unknown as { onRpc: unknown }).onRpc = realOnRpc.bind(agent);
    for (let i = 0; i < 40; i++) {
      const dlq = await client.listDeadLetters(AGENT);
      if (dlq.length > 0) {
        assert.equal(dlq[0]?.reason.includes("max_deliver"), true);
        assert.equal(dlq[0]?.deliveries, 2);
        break;
      }
      await new Promise((r) => setTimeout(r, 500));
    }
    const dlq = await client.listDeadLetters(AGENT);
    assert.equal(dlq.length, 1, "exactly one dead-lettered request");
    const redriven = await client.redriveDeadLetters(AGENT);
    assert.equal(redriven, 1);
    for (let i = 0; i < 40 && handled === before; i++) {
      await new Promise((r) => setTimeout(r, 250));
    }
    assert.equal(handled, before + 1, "redriven request reached the handler");
    assert.equal((await client.listDeadLetters(AGENT)).length, 0, "DLQ drained by redrive");
  });
});
