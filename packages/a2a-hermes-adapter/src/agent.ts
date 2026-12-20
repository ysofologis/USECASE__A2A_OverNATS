/**
 * A2A agent that is backed by a real Hermes Agent.
 *
 * `serveHermesAgent()` plugs into `a2a-nats-client`'s `serveAgent()`, so a
 * Hermes agent appears on the mesh with an Agent Card, answers `message/send`
 * and `message/stream`, and can be canceled — while every task is simply one
 * `hermes chat` turn (see hermes.ts for the verified CLI surface).
 *
 * Context mapping (the one non-obvious decision, mirrored from the OpenClaw
 * adapter): an A2A `contextId` is mapped onto a persistent Hermes **session**.
 * Unlike OpenClaw's deterministic session keys, Hermes session ids are opaque
 * and minted by the CLI, so the adapter keeps an in-memory
 * `contextId → sessionId` map: the first task in a context starts a fresh
 * session, follow-up tasks in the same context `--resume` it. Consequence
 * (documented limitation): continuity survives only inside the adapter
 * process — a restart starts fresh sessions for old contexts.
 *
 * Streaming note: the CLI returns the assistant text when the turn finishes, so
 * progress is coarse — one WORKING update before the turn, the reply as an
 * artifact and in the terminal status message. Same documented v0.1 limit as
 * the OpenClaw adapter.
 */
import {
  serveAgent,
  type AgentSkillDef,
  type ServedAgent,
  type TaskContext,
} from "a2a-nats-client";
import type { Part } from "a2a-nats-binding";
import {
  runHermesTurn,
  startHermesTurn,
  type HermesTurnResult,
} from "./hermes.js";

export interface HermesAgentOptions {
  /** A2A agent id — becomes the NATS subject token `a2a.v1.agent.<agentId>`. */
  agentId: string;
  /** Display name in the Agent Card. Defaults to the id. */
  name?: string;
  description?: string;
  /** Skills advertised for capability-based discovery. */
  skills?: AgentSkillDef[];
  version?: string;
  /** Broker URL; defaults to NATS_URL or nats://nats.my:4222. */
  natsUrl?: string;
  /** `provider/model` override for every turn this agent runs. */
  model?: string;
  /** Cap on tool-calling iterations per turn (`--max-turns`). */
  maxTurns?: number;
  /**
   * Watchdog deadline in seconds per turn. Hermes has no per-turn CLI deadline
   * that every provider accepts, so this is enforced by our kill switch.
   */
  timeoutSec?: number;
  /** Hermes binary name or path. */
  bin?: string;
  /** How often the handler checks for a cooperative cancel (ms). */
  cancelPollMs?: number;
  /** Log each turn (start, duration, state) to stdout. */
  verbose?: boolean;
  /** JetStream-backed discovery index + task snapshots (broker needs -js). */
  durable?: boolean;
  /** Retention for persisted task snapshots (default 24 h). */
  taskRetentionMs?: number;
  /** Durable-mode request work-queue tuning, passed through to serveAgent. */
  requestStream?: boolean;
  reqMaxDeliver?: number;
  reqAckWaitMs?: number;
  reqRetentionMs?: number;
  onDurableError?: (err: unknown) => void;
}

/** Default skill so a freshly bridged agent is still discoverable by name. */
const DEFAULT_SKILLS = (): AgentSkillDef[] => [
  {
    id: "chat",
    name: "Talk to the Hermes agent",
    description: "General turn on the Hermes agent behind this A2A agent.",
    tags: ["hermes", "chat"],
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

/** Compact run metadata, exposed to callers as a JSON artifact. */
function metaArtifact(result: HermesTurnResult): { id: string; name: string; parts: Part[] } {
  return {
    id: "hermes-run",
    name: "Hermes run metadata",
    parts: [
      {
        mediaType: "application/json",
        text: JSON.stringify(
          {
            sessionId: result.sessionId,
            durationMs: result.durationMs,
            tokens: result.tokens,
            exitCode: result.exitCode,
          },
          null,
          2,
        ),
      },
    ],
  };
}

/**
 * Serve a Hermes agent on the NATS A2A mesh.
 *
 * ```ts
 * const served = await serveHermesAgent({
 *   agentId: "hermes-researcher",
 *   model: "openrouter/glm-flash-latest",
 *   skills: [{ id: "research", name: "Research", description: "Deep research on a topic", tags: ["research"] }],
 * });
 * ```
 */
export async function serveHermesAgent(opts: HermesAgentOptions): Promise<ServedAgent> {
  const cancelPollMs = opts.cancelPollMs ?? 250;
  const log = (line: string): void => {
    if (opts.verbose) console.log(`[hermes-a2a] ${new Date().toISOString()} ${line}`);
  };

  // contextId → Hermes session id. In-memory by design: Hermes session ids are
  // CLI-minted opaque strings, so there is nothing deterministic to rebuild
  // from. See the module comment.
  const sessions = new Map<string, string>();

  const handler = async (ctx: TaskContext): Promise<void> => {
    const prompt = promptOf(ctx.message.parts);
    if (!prompt.trim()) {
      log(`task ${ctx.task.id}: empty prompt → FAILED`);
      await ctx.fail("no usable content in the message parts (expected text, data or a file reference)");
      return;
    }

    const resumeId = ctx.task.contextId ? sessions.get(ctx.task.contextId) : undefined;
    const continued = resumeId !== undefined;
    log(
      `task ${ctx.task.id}: hermes session=${resumeId ?? "(new)"}${continued ? ` (context ${ctx.task.contextId})` : ""}`,
    );
    await ctx.working(`running hermes agent${continued ? " (continuing session)" : ""}…`);

    const turn = startHermesTurn({
      message: prompt,
      ...(resumeId ? { sessionId: resumeId } : {}),
      ...(opts.model ? { model: opts.model } : {}),
      ...(opts.maxTurns !== undefined ? { maxTurns: opts.maxTurns } : {}),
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
      if (result.sessionId && ctx.task.contextId) {
        sessions.set(ctx.task.contextId, result.sessionId);
      }
      const reply = result.text.trim() || "(the agent returned an empty reply)";
      log(`task ${ctx.task.id}: completed in ${result.durationMs ?? "?"}ms (${reply.length} chars)`);
      await ctx.artifact("hermes-reply", [{ text: reply }], {
        name: "hermes reply",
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
      name: opts.name ?? `${opts.agentId} (hermes)`,
      description:
        opts.description ??
        `Hermes Agent exposed as an A2A agent over NATS (one hermes chat turn per task).`,
      skills: opts.skills?.length ? opts.skills : DEFAULT_SKILLS(),
      ...(opts.natsUrl ? { natsUrl: opts.natsUrl } : {}),
      ...(opts.version ? { version: opts.version } : {}),
      ...(opts.durable !== undefined ? { durable: opts.durable } : {}),
      ...(opts.taskRetentionMs !== undefined ? { taskRetentionMs: opts.taskRetentionMs } : {}),
      ...(opts.requestStream !== undefined ? { requestStream: opts.requestStream } : {}),
      ...(opts.reqMaxDeliver !== undefined ? { reqMaxDeliver: opts.reqMaxDeliver } : {}),
      ...(opts.reqAckWaitMs !== undefined ? { reqAckWaitMs: opts.reqAckWaitMs } : {}),
      ...(opts.reqRetentionMs !== undefined ? { reqRetentionMs: opts.reqRetentionMs } : {}),
      ...(opts.onDurableError !== undefined ? { onDurableError: opts.onDurableError } : {}),
    },
    handler,
  );
}

/** One-shot helper: run a turn without serving (used by tests and scripts). */
export { runHermesTurn };
