/**
 * a2a-nats-client — the "least effort" integration layer for vendor agents.
 *
 * Two entry points:
 *
 * 1. `A2AClient`  — call other agents (send/stream/tasks/discovery).
 * 2. `serveAgent` — expose your handler as a discoverable A2A agent.
 *
 * Everything below the integration surface (envelopes, subjects, heartbeats,
 * ProtoJSON) is handled by `a2a-nats-binding`.
 */
import {
  A2ANatsAgent,
  A2ANatsClient,
  type AgentSkillDef,
  type TaskContext,
  type TaskHandler,
  type SendOptions,
  type SendMessageResult,
  type StreamEvent,
  type ClientOptions,
} from "a2a-nats-binding";
export type {
  AgentCard,
  AgentSkill,
  Message,
  Part,
  Task,
  TaskState,
  TaskStatusUpdateEvent,
  TaskArtifactUpdateEvent,
} from "a2a-nats-binding";
export { A2AOperationError, A2ATimeoutError, A2AProtocolError, TaskFailed } from "a2a-nats-binding";

export { A2ANatsClient };
export {
  startCliTurn,
  KILL_GRACE_MS,
  type CliTurnSpec,
  type CliTurnHandle,
  type CliTurnErrorLike,
  type CliTurnErrorFactory,
  type CliTurnFailureKind,
} from "./cli-turn.js";
export type { SendOptions, SendMessageResult, StreamEvent, ClientOptions };
export type { QueueStats, DeadLetterEntry } from "a2a-nats-binding";

/** Options for `serveAgent` — the minimal vendor-facing surface. */
export interface ServeAgentOptions {
  /** Stable id; becomes the NATS subject token `a2a.v1.agent.<agentId>`. */
  agentId: string;
  /** Human-readable name for the AgentCard. */
  name: string;
  description: string;
  /** Declared skills; other agents discover you by these. */
  skills: AgentSkillDef[];
  /** Broker URL, e.g. `nats://nats.my:4222`. Default: NATS_URL env or nats://nats.my:4222. */
  natsUrl?: string;
  version?: string;
  /**
   * Durable mode: JetStream-backed discovery index + task snapshots.
   * Requires a broker with JetStream enabled; core behaviour is unchanged if
   * JetStream writes fail (they are best-effort, see binding docs).
   */
  durable?: boolean;
  /** Retention for persisted task snapshots (default 24 h). */
  taskRetentionMs?: number;
  /** Disable the durable-mode request work-queue (default true with durable). */
  requestStream?: boolean;
  /** Max delivery attempts before a queued request is dead-lettered (default 5). */
  reqMaxDeliver?: number;
  /** How long a handler may run before the queue redelivers (default 10 min). */
  reqAckWaitMs?: number;
  /** Retention for the per-agent request stream (default 24 h). */
  reqRetentionMs?: number;
  /** Notified when a best-effort JetStream operation fails. */
  onDurableError?: (err: unknown) => void;
}

export interface ServedAgent {
  /** AgentCard currently advertised. */
  card: ReturnType<A2ANatsAgent["buildAgentCard"]>;
  /** Stop serving (drain connection). */
  stop(): Promise<void>;
  /** Internal agent handle for advanced use. */
  agent: A2ANatsAgent;
}

/**
 * Serve a task handler as an A2A agent over NATS.
 *
 * ```ts
 * const served = await serveAgent(
 *   { agentId: "my-agent", name: "My Agent", description: "...", skills: [...] },
 *   async (ctx) => {
 *     const text = ctx.message.parts.find(p => "text" in p)?.text ?? "";
 *     await ctx.complete(`you said: ${text}`);
 *   },
 * );
 * ```
 */
export async function serveAgent(
  opts: ServeAgentOptions,
  handler: TaskHandler,
): Promise<ServedAgent> {
  const natsUrl = opts.natsUrl ?? process.env.NATS_URL ?? "nats://nats.my:4222";
  const agent = new A2ANatsAgent({
    agentId: opts.agentId,
    humanName: opts.name,
    description: opts.description,
    skills: opts.skills,
    natsUrl,
    ...(opts.version !== undefined ? { version: opts.version } : {}),
    ...(opts.durable !== undefined ? { durable: opts.durable } : {}),
    ...(opts.taskRetentionMs !== undefined ? { taskRetentionMs: opts.taskRetentionMs } : {}),
    ...(opts.requestStream !== undefined ? { requestStream: opts.requestStream } : {}),
    ...(opts.reqMaxDeliver !== undefined ? { reqMaxDeliver: opts.reqMaxDeliver } : {}),
    ...(opts.reqAckWaitMs !== undefined ? { reqAckWaitMs: opts.reqAckWaitMs } : {}),
    ...(opts.reqRetentionMs !== undefined ? { reqRetentionMs: opts.reqRetentionMs } : {}),
    ...(opts.onDurableError !== undefined ? { onDurableError: opts.onDurableError } : {}),
  });
  agent.onTask(handler);
  await agent.start();
  return {
    card: agent.buildAgentCard(),
    agent,
    stop: () => agent.stop(),
  };
}

/** Default broker URL used by client helpers. */
export function defaultNatsUrl(): string {
  return process.env.NATS_URL ?? "nats://nats.my:4222";
}

/** Convenience factory: connected client with sane defaults. */
export async function connectA2A(opts: Partial<ClientOptions> = {}): Promise<A2ANatsClient> {
  return A2ANatsClient.connect(opts.natsUrl ?? defaultNatsUrl(), {
    ...(opts.clientId !== undefined ? { clientId: opts.clientId } : {}),
    ...(opts.requestTimeoutMs !== undefined ? { requestTimeoutMs: opts.requestTimeoutMs } : {}),
  });
}

/** Extract the first text part of a message (the 90% case for vendor agents). */
export function textOf(parts: ReadonlyArray<Record<string, unknown> | { text?: string; mediaType?: string }>): string {
  const part = parts.find((p) => typeof p.text === "string");
  return part && typeof part.text === "string" ? part.text : "";
}

export type { TaskContext, TaskHandler, AgentSkillDef };
