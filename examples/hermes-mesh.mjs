#!/usr/bin/env node
/**
 * Live cross-adapter mesh demo: a REAL Hermes agent and a REAL OpenClaw agent,
 * each served by its adapter process, trading tasks over NATS.
 *
 *   node examples/hermes-mesh.mjs [--nats nats://nats.my:4222] [--oc-model provider/model]
 *
 * What it exercises end to end (mirrors openclaw-mesh.mjs, but across adapters):
 *   1. discovery        — both adapters (--durable) land in the JetStream index
 *   2. message/stream   — the Hermes researcher streams progress, returns an artifact
 *   3. message/send     — the OpenClaw reviewer consumes the Hermes research text
 *   4. context memory   — a follow-up in the same contextId resumes the same
 *                          Hermes session (--resume), so the agent remembers turn 1
 *   5. tasks/cancel     — a long task is canceled; the CLI child is killed and
 *                          the task lands on TASK_STATE_CANCELED
 */
import { spawn } from "node:child_process";
import { connectA2A, textOf } from "../packages/a2a-nats-client/dist/index.js";

const REPO = new URL("..", import.meta.url).pathname;
const HERMES_CLI = `${REPO}packages/a2a-hermes-adapter/dist/cli.js`;
const OPENCLAW_CLI = `${REPO}packages/a2a-openclaw-adapter/dist/cli.js`;
const argv = process.argv.slice(2);
const flag = (name, fallback) => {
  const i = argv.indexOf(`--${name}`);
  return i === -1 ? fallback : argv[i + 1];
};
const OC_MODEL = flag("oc-model", "bifrost/deepseek/deepseek-flash");
const NATS = flag("nats", process.env.NATS_URL ?? "nats://nats.my:4222");
const TURN_TIMEOUT = flag("timeout-sec", "240");

/** Start one adapter process and tee its logs into the transcript. */
function serveAgentProcess(cli, args) {
  const child = spawn(process.execPath, [cli, ...args], {
    stdio: ["ignore", "pipe", "pipe"],
    env: process.env,
  });
  const tee = (stream) =>
    stream.setEncoding("utf8").on("data", (chunk) => {
      for (const line of chunk.split("\n").filter((l) => l.trim())) {
        console.log(`    ${String(line).trim()}`);
      }
    });
  tee(child.stdout);
  tee(child.stderr);
  return child;
}

const children = [];
let client;
let failed = false;

async function cleanup(code) {
  for (const child of children) child.kill("SIGTERM");
  await new Promise((r) => setTimeout(r, 500));
  await client?.close();
  process.exit(code);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

try {
  console.log(`\n=== A2A over NATS — cross-adapter live mesh: Hermes ↔ OpenClaw (${NATS}) ===\n`);

  // ---------------------------------------------------------------- step 1
  console.log("== 1. start one Hermes adapter and one OpenClaw adapter ==");
  children.push(
    serveAgentProcess(HERMES_CLI, [
      "--agent-id", "hermes-researcher",
      "--name", "Researcher (Hermes)",
      "--description", `Hermes Agent on the A2A/NATS mesh (one hermes chat turn per task)`,
      "--skill", "research:Answer a research question in 3 short bullets with sources",
      "--max-turns", "6",
      "--timeout-sec", TURN_TIMEOUT,
      "--nats", NATS,
      "--durable",
      "--verbose",
    ]),
    serveAgentProcess(OPENCLAW_CLI, [
      "--openclaw-agent", "reviewer",
      "--agent-id", "oc-reviewer",
      "--name", "Reviewer (OpenClaw)",
      "--description", `OpenClaw agent "reviewer" on the A2A/NATS mesh`,
      "--model", OC_MODEL,
      "--skill", "review:Review a piece of text and list the concrete problems",
      "--timeout-sec", TURN_TIMEOUT,
      "--nats", NATS,
      "--durable",
      "--verbose",
    ]),
  );

  client = await connectA2A({ natsUrl: NATS, clientId: "cross-mesh-orchestrator", requestTimeoutMs: 300_000 });

  console.log("\n== 2. discovery (durable JetStream index — instant) ==");
  const waitCard = async (agentId) => {
    for (let i = 0; i < 30; i++) {
      try {
        return await client.getAgentCard(agentId);
      } catch {
        await sleep(500);
      }
    }
    throw new Error(`agent ${agentId} never appeared on the mesh`);
  };
  const researcher = await waitCard("hermes-researcher");
  const reviewer = await waitCard("oc-reviewer");
  const live = await client.listLiveAgents();
  console.log(`  live agents on the bus: ${live.map((c) => c.name).join(", ")}`);
  console.log(`  ${researcher.name} → skills: ${researcher.skills.map((s) => s.id).join(", ")}`);
  console.log(`  ${reviewer.name} → skills: ${reviewer.skills.map((s) => s.id).join(", ")}`);

  // ---------------------------------------------------------------- step 3
  console.log("\n== 3. streaming research task to hermes-researcher ==");
  let researchText = "";
  let researcherTask;
  for await (const ev of client.sendMessageStream(
    "hermes-researcher",
    "In exactly 3 short bullets: what is the Agent2Agent (A2A) protocol?",
  )) {
    if (ev.kind === "status_update") {
      const msg = textOf(ev.statusUpdate?.status.message?.parts ?? []);
      console.log(`  [status] ${ev.statusUpdate?.status.state}${msg ? ` — ${msg.slice(0, 90)}` : ""}`);
    }
    if (ev.kind === "artifact_update") {
      researchText = textOf(ev.artifactUpdate?.artifact.parts ?? []);
      console.log(`  [artifact] ${ev.artifactUpdate?.artifact.artifactId}: ${researchText.length} chars`);
    }
    if (ev.kind === "task") researcherTask = ev.task ?? researcherTask;
  }
  const finalResearch = researcherTask ? await client.getTask("hermes-researcher", researcherTask.id) : undefined;
  console.log(`  final state: ${finalResearch?.status.state}`);
  console.log(`  reply:\n${researchText.split("\n").map((l) => `    ${l}`).join("\n")}`);

  // ---------------------------------------------------------------- step 4
  console.log("\n== 4. hand the Hermes research to the OpenClaw reviewer (sync send) ==");
  const { task: reviewTask } = await client.sendMessage(
    "oc-reviewer",
    `Review these 3 bullets for accuracy and completeness:\n\n${researchText}`,
  );
  const reviewText = textOf(reviewTask?.status.message?.parts ?? []);
  console.log(`  reviewer says (${reviewTask?.status.state}):\n${reviewText.split("\n").map((l) => `    ${l}`).join("\n")}`);

  // ---------------------------------------------------------------- step 5
  console.log("\n== 5. follow-up in the SAME context → same Hermes session (--resume) ==");
  const { task: memoryTask } = await client.sendMessage(
    "hermes-researcher",
    "How many bullets did you just give me? Answer with just the number.",
    { contextId: researcherTask?.contextId },
  );
  const memoryText = textOf(memoryTask?.status.message?.parts ?? []);
  console.log(`  researcher: ${memoryText.split("\n")[0]}`);
  console.log(`  (task ${memoryTask?.id?.slice(0, 8)}… reuses context ${researcherTask?.contextId?.slice(0, 8)}…)`);

  // ---------------------------------------------------------------- step 6
  console.log("\n== 6. cancel a long task on the Hermes adapter ==");
  const { task: longTask } = await client.sendMessage(
    "hermes-researcher",
    "Write a very detailed 2000-word essay about the history of message buses. Take your time.",
    { returnImmediately: true },
  );
  await sleep(2500);
  await client.cancelTask("hermes-researcher", longTask?.id ?? "");
  let state = "unknown";
  for (let i = 0; i < 30; i++) {
    await sleep(250);
    state = (await client.getTask("hermes-researcher", longTask?.id ?? "")).status.state;
    if (state === "TASK_STATE_CANCELED") break;
  }
  console.log(`  task ${longTask?.id?.slice(0, 8)}… after tasks/cancel: ${state}`);
  failed = state !== "TASK_STATE_CANCELED";

  console.log(failed ? "\nFAILED: cancel did not land." : "\ndone.");
} catch (err) {
  console.error(`\nDEMO ERROR: ${err?.stack ?? err}`);
  failed = true;
}
await cleanup(failed ? 1 : 0);
