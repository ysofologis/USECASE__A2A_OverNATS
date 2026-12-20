#!/usr/bin/env node
/**
 * hermes-a2a-agent — put one Hermes Agent on the NATS A2A mesh.
 *
 *   hermes-a2a-agent --agent-id hermes-researcher \
 *     --model openrouter/glm-flash-latest \
 *     --skill research:Deep research on a topic, with sources
 *
 * Flags come from `hermes chat --help` plus live probes (2026-12-20):
 * --query-file -, --format stream-json, --resume, --model, --max-turns,
 * --source tool. No other CLI surface is used.
 */
import { readFileSync } from "node:fs";
import { serveHermesAgent } from "./agent.js";
import { DEFAULT_HERMES_BIN } from "./hermes.js";
import type { AgentSkillDef } from "a2a-nats-client";

const USAGE = `Usage: hermes-a2a-agent [options]

Required:
  --agent-id <id>           A2A agent id on the mesh        (default: hermes-<suffix>)

Options:
  --name <text>             Agent Card display name
  --description <text>      Agent Card description
  --skill <id>:<desc>       Advertised skill (repeatable)
  --skills-file <path>      JSON file with an AgentSkillDef[] (wins over --skill)
  --model <provider/model>  Model override for every turn
  --max-turns <n>           Cap tool-calling iterations per turn
  --timeout-sec <n>         Watchdog deadline per turn      (default: none)
  --nats <url>              Broker URL                      (default: NATS_URL or nats://nats.my:4222)
  --bin <path>              hermes binary                   (default: ${DEFAULT_HERMES_BIN})
  --durable                 JetStream discovery index + task snapshots (broker needs -js)
  --req-max-deliver <n>     Durable mode: deliveries before DLQ   (default 5)
  --req-ack-wait-ms <n>     Durable mode: handler ack window      (default 10 min)
  --req-retention-ms <n>    Durable mode: request stream retention
  --verbose                 Log each task as it runs
  -h, --help                Show this help
`;

interface CliOptions {
  agentId?: string;
  name?: string;
  description?: string;
  skills: AgentSkillDef[];
  model?: string;
  maxTurns?: number;
  timeoutSec?: number;
  nats?: string;
  bin?: string;
  durable: boolean;
  reqMaxDeliver?: number;
  reqAckWaitMs?: number;
  reqRetentionMs?: number;
  verbose: boolean;
  help: boolean;
}

function parseSkill(spec: string): AgentSkillDef {
  const idx = spec.indexOf(":");
  const id = (idx === -1 ? spec : spec.slice(0, idx)).trim();
  const description = (idx === -1 ? `Hermes skill ${id}` : spec.slice(idx + 1)).trim();
  if (!id) throw new Error(`--skill needs an id ("--skill research:does research")`);
  return { id, name: id, description, tags: ["hermes", id] };
}

function positiveInt(flag: string, value: string): number {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0 || !Number.isInteger(n)) {
    throw new Error(`${flag} must be a positive integer`);
  }
  return n;
}

export function parseArgs(argv: string[]): CliOptions {
  const opts: CliOptions = { skills: [], durable: false, verbose: false, help: false };
  const take = (i: number, flag: string): string => {
    const value = argv[i + 1];
    if (value === undefined || value.startsWith("--")) throw new Error(`${flag} needs a value`);
    return value;
  };

  for (let i = 0; i < argv.length; i++) {
    const flag = argv[i]!;
    switch (flag) {
      case "-h":
      case "--help":
        opts.help = true;
        break;
      case "--agent-id":
        opts.agentId = take(i, flag);
        i++;
        break;
      case "--name":
        opts.name = take(i, flag);
        i++;
        break;
      case "--description":
        opts.description = take(i, flag);
        i++;
        break;
      case "--skill":
        opts.skills.push(parseSkill(take(i, flag)));
        i++;
        break;
      case "--skills-file": {
        const path = take(i, flag);
        const parsed = JSON.parse(readFileSync(path, "utf8")) as unknown;
        if (!Array.isArray(parsed)) throw new Error(`${path} must contain an array of skills`);
        opts.skills = parsed as AgentSkillDef[];
        i++;
        break;
      }
      case "--model":
        opts.model = take(i, flag);
        i++;
        break;
      case "--max-turns":
        opts.maxTurns = positiveInt(flag, take(i, flag));
        i++;
        break;
      case "--timeout-sec":
        opts.timeoutSec = positiveInt(flag, take(i, flag));
        i++;
        break;
      case "--nats":
        opts.nats = take(i, flag);
        i++;
        break;
      case "--bin":
        opts.bin = take(i, flag);
        i++;
        break;
      case "--durable":
        opts.durable = true;
        break;
      case "--req-max-deliver":
        opts.reqMaxDeliver = positiveInt(flag, take(i, flag));
        i++;
        break;
      case "--req-ack-wait-ms":
        opts.reqAckWaitMs = positiveInt(flag, take(i, flag));
        i++;
        break;
      case "--req-retention-ms":
        opts.reqRetentionMs = positiveInt(flag, take(i, flag));
        i++;
        break;
      case "--verbose":
        opts.verbose = true;
        break;
      default:
        throw new Error(`unknown option ${flag}`);
    }
  }
  return opts;
}

async function main(): Promise<void> {
  let opts: CliOptions;
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (err) {
    console.error(`${(err as Error).message}\n`);
    console.error(USAGE);
    process.exit(2);
    return;
  }
  if (opts.help) {
    console.log(USAGE);
    return;
  }
  if (!opts.agentId) {
    console.error("--agent-id is required\n");
    console.error(USAGE);
    process.exit(2);
    return;
  }

  const served = await serveHermesAgent({
    agentId: opts.agentId,
    ...(opts.name ? { name: opts.name } : {}),
    ...(opts.description ? { description: opts.description } : {}),
    ...(opts.skills.length ? { skills: opts.skills } : {}),
    ...(opts.model ? { model: opts.model } : {}),
    ...(opts.maxTurns !== undefined ? { maxTurns: opts.maxTurns } : {}),
    ...(opts.timeoutSec !== undefined ? { timeoutSec: opts.timeoutSec } : {}),
    verbose: opts.verbose,
    ...(opts.nats ? { natsUrl: opts.nats } : {}),
    ...(opts.bin ? { bin: opts.bin } : {}),
    ...(opts.durable ? { durable: true } : {}),
    ...(opts.reqMaxDeliver !== undefined ? { reqMaxDeliver: opts.reqMaxDeliver } : {}),
    ...(opts.reqAckWaitMs !== undefined ? { reqAckWaitMs: opts.reqAckWaitMs } : {}),
    ...(opts.reqRetentionMs !== undefined ? { reqRetentionMs: opts.reqRetentionMs } : {}),
  });

  const agentId = opts.agentId;
  console.log(`[hermes-a2a] ${agentId} → hermes chat`);
  console.log(`[hermes-a2a] card: ${served.card.name}`);
  console.log(`[hermes-a2a] skills: ${served.card.skills.map((s) => s.id).join(", ") || "(default chat)"}`);
  console.log(`[hermes-a2a] broker: ${opts.nats ?? process.env.NATS_URL ?? "nats://nats.my:4222"}`);
  if (opts.durable) console.log("[hermes-a2a] durable: JetStream discovery index + task snapshots");
  console.log(`[hermes-a2a] ctrl-c to withdraw`);

  const stop = async () => {
    console.log(`\n[hermes-a2a] withdrawing ${agentId}…`);
    await served.stop();
    process.exit(0);
  };
  process.on("SIGINT", () => void stop());
  process.on("SIGTERM", () => void stop());

  if (opts.verbose) {
    console.log("[hermes-a2a] verbose: each task logs its hermes session, duration and state");
  }
}

await main();
