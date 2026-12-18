/**
 * A2A agent that is backed by a real OpenClaw agent.
 *
 * `serveOpenClawAgent()` plugs into `a2a-nats-client`'s `serveAgent()`, so the
 * OpenClaw agent appears on the mesh with an Agent Card, answers `message/send`
 * and `message/stream`, and can be canceled — while every task is simply one
 * `openclaw agent` turn.
 *
 * Context mapping (the one non-obvious decision): an A2A `contextId` is mapped
 * onto an OpenClaw **session key**, `agent:<openclawAgent>:a2a-<contextId>`.
 * A2A says a refinement is a *new task in the same context* (tasks are
 * immutable), so continuity has to live somewhere else — the OpenClaw session
 * is the natural home, and the mapping makes follow-ups in one context see the
 * earlier turns.
 *
 * Streaming note: the CLI returns the assistant text when the turn finishes, so
 * progress is coarse — one WORKING update before the turn, the reply as an
 * artifact and in the terminal status message. That is a documented v0.1 limit,
 * not a silent one.
 */
import {
  serveAgent,
  type AgentSkillDef,
  type ServedAgent,
  type TaskContext,
} from "a2a-nats-client";
import type { Part } from "a2a-nats-binding";
import {
  runOpenClawTurn,
  startOpenClawTurn,
  type OpenClawThinking,
  type OpenClawTurnResult,
} from "./openclaw.js";

export interface OpenClawAgentOptions {
  /** A2A agent id — becomes the NATS subject token `a2a.v1.agent.<agentId>`. */
  agentId: string;
  /** OpenClaw agent id from `openclaw agents list`. */
  openclawAgent: string;
  /** Display name in the Agent Card. Defaults to the two ids. */
  name?: string;
  description?: string;
  /** Skills advertised for capability-based discovery. */
  skills?: AgentSkillDef[];
  version?: string;
  /** Broker URL; defaults to NATS_URL or nats://nats.my:4222. */
  natsUrl?: string;
  /** `provider/model` override for every turn this agent runs. */
  model?: string;
  thinking?: OpenClawThinking;
  /** Per-turn deadline in seconds (CLI `--timeout`, plus a kill grace). */
  timeoutSec?: number;
  /** OpenClaw binary name or path. */
  bin?: string;
  /** How often the handler checks for a cooperative cancel (ms). */
  cancelPollMs?: number;
  /** Log each turn (start, duration, state) to stdout. */
  verbose?: boolean;
  /** JetStream-backed discovery index + task snapshots (broker needs -js). */
  durable?: boolean;
  /** Retention for persisted task snapshots (default 24 h). */
  taskRetentionMs?: number;
}

/** Default skill so a freshly bridged agent is still discoverable by name. */
const DEFAULT_SKILLS = (openclawAgent: string): AgentSkillDef[] => [
  {
    id: "chat",
    name: `Talk to ${openclawAgent}`,
    description: `General turn on the OpenClaw agent "${openclawAgent}".`,
    tags: ["openclaw", "chat"],
  },
];

/**
 * Flatten an A2A message into a single prompt. Text parts are joined; data
 * parts become fenced JSON so the agent can actually read structured input from
 * another agent; url/raw parts are referenced, not fetched (v0.1).
 */
export function promptOf(parts: readonly Part[]): string {
  const blocks: string[] = [];
  for (const part of parts) {
    if (typeof part.text === "string" && part.text.length > 0) {
      blocks.push(part.text);
    } else if (part.data !== undefined) {
      blocks.push("```json\n" + JSON.stringify(part.data, null, 2) + "\n```");
    } else if (typeof part.url === "string" && part.url) {
      blocks.push(`[file ${part.filename ?? "attachment"}: ${part.url}]`);
    } else if (typeof part.raw === "string" && part.raw) {
      blocks.push(`[inline ${part.mediaType ?? "binary"} attachment: ${part.filename ?? "unnamed"}]`);
    }
  }
  return blocks.join("\n\n");
}

/** `agent:<openclawAgent>:a2a-<contextId>` with the id clamped to a safe charset. */
export function sessionKeyFor(openclawAgent: string, contextId: string | undefined): string {
  const token = (contextId ?? "ephemeral")
    .toLowerCase()
    .replace(/[^a-z0-9._-]/g, "-")
    .slice(0, 48);
  return `agent:${openclawAgent}:a2a-${token}`;
}

/** Compact run metadata, exposed to callers as a JSON artifact. */
function metaArtifact(result: OpenClawTurnResult): { id: string; name: string; parts: Part[] } {
  return {
    id: "openclaw-run",
    name: "OpenClaw run metadata",
    parts: [
      {
        mediaType: "application/json",
        text: JSON.stringify(
          {
            runId: result.runId,
            model: result.model,
            sessionId: result.sessionId,
            sessionKey: result.sessionKey,
            durationMs: result.durationMs,
            aborted: result.aborted,
          },
          null,
          2,
        ),
      },
    ],
  };
}

/**
 * Serve an OpenClaw agent on the NATS A2A mesh.
 *
 * ```ts
 * const served = await serveOpenClawAgent({
 *   agentId: "oc-researcher",
 *   openclawAgent: "researcher",
 *   model: "bifrost/deepseek/deepseek-flash",
 *   skills: [{ id: "research", name: "Research", description: "Deep research on a topic", tags: ["research"] }],
 * });
 * ```
 */
export async function serveOpenClawAgent(opts: OpenClawAgentOptions): Promise<ServedAgent> {
  const cancelPollMs = opts.cancelPollMs ?? 250;
  const log = (line: string): void => {
    if (opts.verbose) console.log(`[openclaw-a2a] ${new Date().toISOString()} ${line}`);
  };

  const handler = async (ctx: TaskContext): Promise<void> => {
    const prompt = promptOf(ctx.message.parts);
    if (!prompt.trim()) {
      log(`task ${ctx.task.id}: empty prompt → FAILED`);
      await ctx.fail("no usable content in the message parts (expected text, data or a file reference)");
      return;
    }

    const sessionKey = sessionKeyFor(opts.openclawAgent, ctx.task.contextId);
    const continued = (ctx.task.history?.length ?? 0) > 1;
    log(`task ${ctx.task.id}: openclaw:${opts.openclawAgent} session=${sessionKey}${continued ? " (continuing)" : ""}`);
    await ctx.working(
      `running openclaw agent "${opts.openclawAgent}"${continued ? " (continuing session)" : ""}…`,
    );

    const turn = startOpenClawTurn({
      openclawAgent: opts.openclawAgent,
      message: prompt,
      sessionKey,
      ...(opts.model ? { model: opts.model } : {}),
      ...(opts.thinking ? { thinking: opts.thinking } : {}),
      ...(opts.timeoutSec !== undefined ? { timeoutSec: opts.timeoutSec } : {}),
      ...(opts.bin ? { bin: opts.bin } : {}),
    });

    // Cooperative cancel: tasks/cancel marks the task, we notice here and stop
    // the CLI child. The next status update then becomes TASK_STATE_CANCELED.
    let canceling = false;
    const poll = setInterval(() => {
      if (!canceling && ctx.cancelRequested()) {
        canceling = true;
        turn.kill();
      }
    }, cancelPollMs);
    poll.unref?.();

    try {
      const result = await turn.result;
      const reply = result.text.trim() || "(the agent returned an empty reply)";
      log(`task ${ctx.task.id}: completed in ${result.durationMs ?? "?"}ms (${reply.length} chars)`);
      await ctx.artifact("openclaw-reply", [{ text: reply }], {
        name: `${opts.openclawAgent} reply`,
        lastChunk: true,
      });
      await ctx.complete(reply, [metaArtifact(result)]);
    } catch (err) {
      if (canceling) {
        log(`task ${ctx.task.id}: canceled by client request`);
        // Emit any status: the harness converts the first non-terminal update
        // after a cancel request into TASK_STATE_CANCELED.
        await ctx.working("canceled by client request");
        return;
      }
      const message = err instanceof Error ? err.message : String(err);
      const detail = err && typeof err === "object" && "detail" in err && typeof err.detail === "string" && err.detail
        ? ` | ${err.detail.trim().slice(-300)}`
        : "";
      log(`task ${ctx.task.id}: failed — ${message}`);
      await ctx.fail(`${message}${detail}`);
    } finally {
      clearInterval(poll);
    }
  };

  return serveAgent(
    {
      agentId: opts.agentId,
      name: opts.name ?? `${opts.agentId} (openclaw:${opts.openclawAgent})`,
      description:
        opts.description ??
        `OpenClaw agent "${opts.openclawAgent}" exposed as an A2A agent over NATS.`,
      skills: opts.skills?.length ? opts.skills : DEFAULT_SKILLS(opts.openclawAgent),
      ...(opts.natsUrl ? { natsUrl: opts.natsUrl } : {}),
      ...(opts.version ? { version: opts.version } : {}),
      ...(opts.durable !== undefined ? { durable: opts.durable } : {}),
      ...(opts.taskRetentionMs !== undefined ? { taskRetentionMs: opts.taskRetentionMs } : {}),
    },
    handler,
  );
}

/** One-shot helper: run a turn without serving (used by tests and scripts). */
export { runOpenClawTurn };
