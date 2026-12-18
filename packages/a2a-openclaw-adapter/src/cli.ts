#!/usr/bin/env node
/**
 * openclaw-a2a-agent — put one OpenClaw agent on the NATS A2A mesh.
 *
 *   openclaw-a2a-agent --openclaw-agent researcher \
 *     --model bifrost/deepseek/deepseek-flash \
 *     --skill research:Deep research on a topic, with sources
 *
 * Flags come from `openclaw agent --help` (2026.12.14): --agent, --json,
 * --session-key, --model, --thinking, --timeout. No other CLI surface is used.
 */
import { readFileSync } from "node:fs";
import { serveOpenClawAgent } from "./agent.js";
import { DEFAULT_OPENCLAW_BIN, type OpenClawThinking } from "./openclaw.js";
import type { AgentSkillDef } from "a2a-nats-client";

const USAGE = `Usage: openclaw-a2a-agent [options]

Required:
  --openclaw-agent <id>     OpenClaw agent to expose (see: openclaw agents list)

Options:
  --agent-id <id>           A2A agent id on the mesh        (default: oc-<openclaw-agent>)
  --name <text>             Agent Card display name
  --description <text>      Agent Card description
  --skill <id>:<desc>       Advertised skill (repeatable)
  --skills-file <path>      JSON file with an AgentSkillDef[] (wins over --skill)
  --model <provider/model>  Model override for every turn
  --thinking <level>        off|minimal|low|medium|high|xhigh|adaptive|max
  --timeout-sec <n>         Per-turn deadline in seconds    (default: 300)
  --nats <url>              Broker URL                      (default: NATS_URL or nats://nats.my:4222)
  --bin <path>              openclaw binary                 (default: ${DEFAULT_OPENCLAW_BIN})
  --durable                 JetStream discovery index + task snapshots (broker needs -js)
  --verbose                 Log each task as it runs
  -h, --help                Show this help
`;

interface CliOptions {
  openclawAgent?: string;
  agentId?: string;
  name?: string;
  description?: string;
  skills: AgentSkillDef[];
  model?: string;
  thinking?: OpenClawThinking;
  timeoutSec: number;
  nats?: string;
  bin?: string;
  durable: boolean;
  verbose: boolean;
  help: boolean;
}

const THINKING_LEVELS: OpenClawThinking[] = [
  "off",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "adaptive",
  "max",
];

function parseSkill(spec: string): AgentSkillDef {
  const idx = spec.indexOf(":");
  const id = (idx === -1 ? spec : spec.slice(0, idx)).trim();
  const description = (idx === -1 ? `OpenClaw skill ${id}` : spec.slice(idx + 1)).trim();
  if (!id) throw new Error(`--skill needs an id ("--skill research:does research")`);
  return { id, name: id, description, tags: ["openclaw", id] };
}

export function parseArgs(argv: string[]): CliOptions {
  const opts: CliOptions = { skills: [], timeoutSec: 300, durable: false, verbose: false, help: false };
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
      case "--openclaw-agent":
        opts.openclawAgent = take(i, flag);
        i++;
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
      case "--thinking": {
        const level = take(i, flag) as OpenClawThinking;
        if (!THINKING_LEVELS.includes(level)) {
          throw new Error(`--thinking must be one of ${THINKING_LEVELS.join("|")}`);
        }
        opts.thinking = level;
        i++;
        break;
      }
      case "--timeout-sec": {
        const n = Number(take(i, flag));
        if (!Number.isFinite(n) || n <= 0) throw new Error("--timeout-sec must be a positive number");
        opts.timeoutSec = n;
        i++;
        break;
      }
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
      case "--verbose":
        opts.verbose = true;
        break;
      default:
        throw new Error(`unknown option ${flag}`);
    }
  }

  if (!opts.help && !opts.openclawAgent) {
    throw new Error("--openclaw-agent is required");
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

  const agentId = opts.agentId ?? `oc-${opts.openclawAgent}`;
  const served = await serveOpenClawAgent({
    agentId,
    openclawAgent: opts.openclawAgent!,
    ...(opts.name ? { name: opts.name } : {}),
    ...(opts.description ? { description: opts.description } : {}),
    ...(opts.skills.length ? { skills: opts.skills } : {}),
    ...(opts.model ? { model: opts.model } : {}),
    ...(opts.thinking ? { thinking: opts.thinking } : {}),
    timeoutSec: opts.timeoutSec,
    verbose: opts.verbose,
    ...(opts.nats ? { natsUrl: opts.nats } : {}),
    ...(opts.bin ? { bin: opts.bin } : {}),
    ...(opts.durable ? { durable: true } : {}),
  });

  console.log(`[openclaw-a2a] ${agentId} → openclaw:${opts.openclawAgent}`);
  console.log(`[openclaw-a2a] card: ${served.card.name}`);
  console.log(`[openclaw-a2a] skills: ${served.card.skills.map((s) => s.id).join(", ") || "(default chat)"}`);
  console.log(`[openclaw-a2a] broker: ${opts.nats ?? process.env.NATS_URL ?? "nats://nats.my:4222"}`);
  if (opts.durable) console.log("[openclaw-a2a] durable: JetStream discovery index + task snapshots");
  console.log(`[openclaw-a2a] ctrl-c to withdraw`);

  const stop = async () => {
    console.log(`\n[openclaw-a2a] withdrawing ${agentId}…`);
    await served.stop();
    process.exit(0);
  };
  process.on("SIGINT", () => void stop());
  process.on("SIGTERM", () => void stop());

  if (opts.verbose) {
    console.log("[openclaw-a2a] verbose: each task logs its session key, duration and state");
  }
}

await main();
