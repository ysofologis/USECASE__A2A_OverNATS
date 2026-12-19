import {
  connect,
  consumerOpts,
  DiscardPolicy,
  headers as newHeaders,
  JSONCodec,
  nanos,
  RetentionPolicy,
  StorageType,
} from "nats";
import type {
  ConnectionOptions,
  JetStreamSubscription,
  JsMsg,
  Msg,
  NatsConnection,
  Subscription,
  KV,
} from "nats";
import {
  A2A_PROTOCOL_VERSION,
  BINDING_VERSION,
  DISCOVERY,
  HDR_CORRELATION_ID,
  HDR_DLQ_DELIVERIES,
  HDR_DLQ_REASON,
  HDR_REPLY_TO,
  HDR_TASK_ID,
  HEARTBEAT_INTERVAL_MS,
  KV_DISCOVERY_BUCKET,
  NATS_BINDING_URI,
  OFFLINE_AFTER_MS,
  OP,
  REQ_ACK_WAIT_MS,
  REQ_CONSUMER_NAME,
  REQ_MAX_DELIVER,
  REQ_RETENTION_MS,
  SUBJECT_PREFIX,
  isPubMsg,
  isTerminalState,
  requestStreamFor,
  subjects,
  taskBucketFor,
  type DiscoveryEntry,
} from "./contract.js";
import type { A2AError } from "./contract.js";
import type {
  CancelTaskRequest,
  Artifact,
  GetTaskRequest,
  ListTasksRequest,
  ListTasksResponse,
  Message,
  Part,
  SendMessageRequest,
  SendMessageResponse,
  Task,
  TaskArtifactUpdateEvent,
  TaskStatusUpdateEvent,
} from "./types.js";
import {
  getHeader,
  makeA2AError,
  makeHeaders,
  makePubEvent,
  makePubMsg,
  natsInterfaceUrl,
  nowIso,
  publishJson,
  sanitizeAgentId,
  uuid,
} from "./util.js";

const jc = JSONCodec();

const delay = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** Max tasks kept in memory (oldest terminal tasks are pruned first). */
const MAX_TASKS = 1000;

export interface AgentSkillDef {
  id: string;
  name: string;
  description: string;
  tags: string[];
  examples?: string[];
  inputModes?: string[];
  outputModes?: string[];
}

export interface AgentOptions {
  /** Unique agent id (becomes a NATS subject token). */
  agentId: string;
  humanName: string;
  description: string;
  skills: AgentSkillDef[];
  /** NATS server URL(s), e.g. `nats://nats.my:4222`. */
  natsUrl: string;
  /** Extra AgentCard fields. */
  provider?: { organization: string; url: string };
  version?: string;
  /** Default media types. */
  inputModes?: string[];
  outputModes?: string[];
  /** Publish discovery adverts (default true). */
  advertise?: boolean;
  /**
   * Durable mode: keep the AgentCard in the shared JetStream discovery index
   * (`A2A_V1_DISCOVERY`, refreshed every heartbeat, auto-expired by TTL), write
   * every Task mutation through to a per-agent KV bucket, and run a JetStream
   * request work-queue so sends published while the agent is down (or crash
   * mid-handler) are redelivered on restart. See README "Durable mode".
   */
  durable?: boolean;
  /** Retention for persisted task snapshots (default 24 h). */
  taskRetentionMs?: number;
  /**
   * Durable-mode request work-queue (default true when `durable` is set).
   * When on, clients may publish `message/send`-style requests to
   * `a2a.v1.agent.<id>.req` (JetStream); the agent consumes them with a
   * durable consumer, redelivers on failure, and parks poison requests on
   * `...req.dlq` after `reqMaxDeliver` attempts.
   */
  requestStream?: boolean;
  /** Max delivery attempts before a request is dead-lettered (default 5). */
  reqMaxDeliver?: number;
  /** Ack wait: how long a handler may run before redelivery (default 10 min). */
  reqAckWaitMs?: number;
  /** Message retention on the request stream (default 24 h). */
  reqRetentionMs?: number;
  /** Called when a best-effort JetStream write fails (default: silent). */
  onDurableError?: (err: unknown) => void;
}

/**
 * Handler-facing context: the task + helpers to stream progress without
 * knowing about NATS. The handler must either return a result (auto-completed
 * as a text/JSON artifact), or call complete()/fail() itself.
 */
export interface TaskContext {
  readonly task: Readonly<Task>;
  readonly message: Readonly<Message>;
  /** Publish a working status update (does not end the task). */
  working(message?: string): Promise<void>;
  /** Stream an artifact. Chunked: `append: true` per chunk, `lastChunk: true` on the last. */
  artifact(
    artifactId: string,
    parts: Part[],
    opts?: { name?: string; append?: boolean; lastChunk?: boolean },
  ): Promise<void>;
  /** Terminate the task as completed. */
  complete(message?: string, artifacts?: Array<{ id: string; parts: Part[]; name?: string }>): Promise<void>;
  /** Terminate the task as failed. */
  fail(message: string): Promise<void>;
  /** True if tasks/cancel was received for this task (cooperative cancel). */
  cancelRequested(): boolean;
}

export type TaskHandler = (ctx: TaskContext) => Promise<void | Message | Part[]>;

/** Thrown by handlers to fail a task with a specific A2A error code. */
export class TaskFailed extends Error {
  constructor(
    message: string,
    public readonly code: A2AError["code"] = "INTERNAL_ERROR",
  ) {
    super(message);
    this.name = "TaskFailed";
  }
}

type PubEventType = "task" | "message" | "status_update" | "artifact_update";

/**
 * An A2A agent exposed over NATS via the pub-msg binding.
 *
 * Operations implemented:
 * - message/send       request/reply (waits for terminal/interrupted state by default)
 * - message/stream     request + streamed PubEvents on the reply subject
 * - tasks/get, tasks/list, tasks/cancel (cooperative)
 * - discovery: agent card request/reply + periodic advertise broadcasts
 */
export class A2ANatsAgent {
  private nc?: NatsConnection;
  private subs: Subscription[] = [];
  private tasks = new Map<string, Task>();
  private cancelRequested = new Set<string>();
  private advertiseTimer?: NodeJS.Timeout;
  private running = false;
  private handler?: TaskHandler;
  private kvCards?: KV;
  private kvTasks?: KV;
  private reqSub?: JetStreamSubscription;
  /** Corr ids currently being processed from the request stream (dup guard). */
  private readonly reqInflight = new Set<string>();
  readonly agentId: string;
  private readonly opts: AgentOptions;

  constructor(opts: AgentOptions) {
    this.opts = opts;
    this.agentId = sanitizeAgentId(opts.agentId);
  }

  /** Register the task handler. Call before start(). */
  onTask(handler: TaskHandler): this {
    this.handler = handler;
    return this;
  }

  /** Connect, subscribe, start advertising. */
  async start(): Promise<void> {
    if (this.running) return;
    const connOpts: ConnectionOptions = {
      servers: [this.opts.natsUrl],
      name: `a2a-agent-${this.agentId}`,
    };
    this.nc = await connect(connOpts);
    this.running = true;

    if (this.opts.durable) await this.initDurable();

    const s = subjects(this.agentId);
    this.subs.push(
      this.nc.subscribe(s.rpc, {
        callback: (err, m) => {
          if (err) return;
          void this.onRpc(m);
        },
      }),
    );

    if (this.opts.advertise !== false) {
      await this.publishAdvert();
      this.advertiseTimer = setInterval(() => void this.publishAdvert(), HEARTBEAT_INTERVAL_MS);
      this.subs.push(
        this.nc.subscribe(DISCOVERY.card(this.agentId), {
          callback: (err, m) => {
            if (err) return;
            this.onCardRequest(m);
          },
        }),
      );
    }
  }

  /** Stop advertising, drop subscriptions, drain the connection. */
  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    if (this.advertiseTimer) clearInterval(this.advertiseTimer);
    // Graceful withdraw: remove ourselves from the durable discovery index.
    // (TTL would also expire the entry if we crash instead of stopping.)
    if (this.kvCards) await this.dur("withdraw", () => this.kvCards!.delete(this.agentId));
    // Let in-flight queued requests finish and ack (no spurious redelivery),
    // but never block shutdown on a hung handler: those messages stay unacked
    // and are redelivered to the next start — which is the point.
    if (this.reqSub) {
      const rs = this.reqSub;
      this.reqSub = undefined;
      await Promise.race([rs.drain().catch(() => rs.unsubscribe()), delay(3000)]);
      try {
        rs.unsubscribe();
      } catch {
        /* already closed */
      }
    }
    for (const sub of this.subs) sub.unsubscribe();
    this.subs = [];
    this.kvCards = undefined;
    this.kvTasks = undefined;
    await this.nc?.drain();
    this.nc = undefined;
  }

  // ------------------------------------------------------------------
  // JetStream durability (opt-in)
  // ------------------------------------------------------------------

  /** Swallow-and-report a best-effort JetStream op so core ops never break. */
  private async dur(label: string, fn: () => Promise<unknown>): Promise<void> {
    try {
      await fn();
    } catch (err) {
      this.opts.onDurableError?.(new Error(`a2a durable ${label}: ${String((err as Error)?.message ?? err)}`));
    }
  }

  /**
   * Create/bind the discovery and per-agent task KV buckets, then reload
   * persisted task snapshots into memory so `tasks/get` and `tasks/list`
   * survive a restart. Called from start() when `durable` is set.
   */
  private async initDurable(): Promise<void> {
    const nc = this.nc!;
    const js = nc.jetstream();
    // Discovery index: shared bucket, one key per agent, refreshed every beat;
    // TTL > offline window so a heartbeat is always present while online.
    this.kvCards = await js.views.kv(KV_DISCOVERY_BUCKET, {
      ttl: OFFLINE_AFTER_MS * 2,
      history: 1,
    });
    // Task snapshots: per-agent bucket, single latest value per task id.
    this.kvTasks = await js.views.kv(taskBucketFor(this.agentId), {
      ttl: this.opts.taskRetentionMs ?? 24 * 60 * 60 * 1000,
      history: 1,
    });
    await this.restoreTasks();
    if (this.opts.requestStream !== false) {
      await this.dur("request-stream", () => this.initRequestStream());
    }
  }

  /**
   * Ensure the per-agent request work-queue (stream + durable push consumer)
   * exists and start consuming. Requests arrive as PubMsg envelopes whose
   * reply inbox travels in the X-A2A-Reply header (JetStream does not persist
   * NATS reply-to, proven empirically on 2.29.3). Unacked deliveries (crash)
   * are redelivered; dispatch failures nack until REQ_MAX_DELIVER then park a
   * copy on the ...req.dlq subject.
   */
  private async initRequestStream(): Promise<void> {
    const nc = this.nc!;
    const js = nc.jetstream();
    const jsm = await nc.jetstreamManager();
    const stream = requestStreamFor(this.agentId);
    const s = subjects(this.agentId);
    try {
      await jsm.streams.info(stream);
    } catch {
      await jsm.streams.add({
        name: stream,
        subjects: [s.req, s.dlq],
        retention: RetentionPolicy.Limits,
        max_msgs: 10_000,
        // Discard.New: a full queue rejects NEW publishes (visible to the client)
        // instead of silently dropping the oldest pending request.
        discard: DiscardPolicy.New,
        max_age: nanos(this.opts.reqRetentionMs ?? REQ_RETENTION_MS),
        storage: StorageType.File,
        // 5-minute window: a client retrying the same correlation id (msgID)
        // cannot enqueue a second copy of the same request.
        duplicate_window: nanos(5 * 60 * 1000),
      });
    }
    // js.subscribe with a durable name: creates the consumer if missing,
    // attaches to the server-side config if it exists (config drift-safe).
    const b = consumerOpts();
    b.manualAck();
    b.ackExplicit();
    b.durable(REQ_CONSUMER_NAME);
    b.ackWait(this.opts.reqAckWaitMs ?? REQ_ACK_WAIT_MS);
    b.maxDeliver(this.opts.reqMaxDeliver ?? REQ_MAX_DELIVER);
    b.deliverAll();
    b.deliverTo(`${s.req}.deliver`);
    // No explicit stream: nats.js resolves it from the subject on first use.
    this.reqSub = await js.subscribe(s.req, b);
    const sub = this.reqSub;
    void (async () => {
      try {
        for await (const m of sub) await this.onStreamMsg(m);
      } catch (err) {
        if (this.running) {
          this.opts.onDurableError?.(
            new Error(`a2a req loop stopped: ${String((err as Error)?.message ?? err)}`),
          );
        }
      }
    })();
  }

  /** Process one delivery from the request work-queue. */
  private async onStreamMsg(m: JsMsg): Promise<void> {
    const corr =
      m.headers?.get(HDR_CORRELATION_ID) || m.headers?.get("Nats-Msg-Id") || "";
    if (corr && this.reqInflight.has(corr)) {
      // Still running here (ack_wait redelivery raced a long handler): extend
      // the ack window instead of executing a second copy.
      m.working();
      return;
    }
    const maxDeliver = this.opts.reqMaxDeliver ?? REQ_MAX_DELIVER;
    const attempts = m.info?.deliveryCount ?? 1;
    if (corr) this.reqInflight.add(corr);
    try {
      // JetStream never persists the NATS reply-to, so the durable path carries
      // the inbox in a header; the facade routes responds to it.
      const effReply = m.headers?.get(HDR_REPLY_TO) ?? "";
      const facade = {
        data: m.data,
        headers: m.headers,
        reply: effReply,
        respond: (d: Uint8Array): void => {
          if (!effReply || !this.nc) return;
          try {
            this.nc.publish(effReply, d);
          } catch {
            /* reply subject gone */
          }
        },
      } as unknown as Msg;
      await this.onRpc(facade);
      try {
        await m.ackAck();
      } catch {
        m.ack();
      }
    } catch {
      // Dispatch-level failure (not a handler task-failure — those reply and
      // ack normally): retry with linear backoff, park on the DLQ at the cap.
      if (attempts >= maxDeliver) await this.moveToDlq(m, corr, attempts);
      else m.nak(Math.min(attempts * 1000, 5000));
    } finally {
      if (corr) this.reqInflight.delete(corr);
    }
  }

  /** Park an unprocessable request on the DLQ subject and ack the delivery. */
  private async moveToDlq(m: JsMsg, corr: string, attempts: number): Promise<void> {
    await this.dur("dlq", async () => {
      const js = this.nc!.jetstream();
      const copy = newHeaders();
      for (const [k, v] of m.headers ?? newHeaders()) {
        // Nats-Msg-Id MUST NOT be copied: inside the duplicate window the
        // server would silently drop the DLQ republish as a duplicate.
        if (k === "Nats-Msg-Id") continue;
        copy.set(k, Array.isArray(v) ? (v[0] ?? "") : v);
      }
      copy.set(HDR_DLQ_REASON, `max_deliver (${this.opts.reqMaxDeliver ?? REQ_MAX_DELIVER}) reached`);
      copy.set(HDR_DLQ_DELIVERIES, String(attempts));
      await js.publish(subjects(this.agentId).dlq, m.data, {
        msgID: `${corr || "req"}-dlq-${Date.now()}`,
        headers: copy,
      });
      m.ack();
    });
  }

  /** Load persisted tasks back into the in-memory map. */
  private async restoreTasks(): Promise<void> {
    if (!this.kvTasks) return;
    // Drain keys() before get() — see listIndexedAgents for why (nats.js
    // 2.29.3 truncates keys() if a get() runs inside its iteration).
    const keys: string[] = [];
    for await (const key of await this.kvTasks.keys()) keys.push(key);
    for (const key of keys) {
      await this.dur("restore", async () => {
        const entry = await this.kvTasks!.get(key);
        if (!entry || entry.operation === "DEL" || entry.value.length === 0) return;
        const task = JSON.parse(new TextDecoder().decode(entry.value)) as Task;
        if (task && typeof task.id === "string") this.tasks.set(task.id, task);
      });
    }
    if (this.tasks.size > MAX_TASKS) this.pruneTasks();
  }

  /** Write-through a task snapshot (best-effort; core ops never block on it). */
  private async persistTask(task: Task): Promise<void> {
    if (!this.kvTasks) return;
    await this.dur("persist", () =>
      this.kvTasks!.put(task.id, new TextEncoder().encode(JSON.stringify(task))),
    );
  }

  get connection(): NatsConnection | undefined {
    return this.nc;
  }

  // ------------------------------------------------------------------
  // AgentCard + discovery
  // ------------------------------------------------------------------

  buildAgentCard() {
    return {
      name: this.opts.humanName,
      description: this.opts.description,
      supportedInterfaces: [
        {
          url: natsInterfaceUrl(this.opts.natsUrl, this.agentId),
          protocolBinding: NATS_BINDING_URI,
          protocolVersion: A2A_PROTOCOL_VERSION,
        },
      ],
      ...(this.opts.provider ? { provider: this.opts.provider } : {}),
      version: this.opts.version ?? BINDING_VERSION,
      capabilities: {
        streaming: true,
        pushNotifications: false, // bus subscriptions replace webhooks
      },
      defaultInputModes: this.opts.inputModes ?? ["text/plain", "application/json"],
      defaultOutputModes: this.opts.outputModes ?? ["text/plain", "application/json"],
      skills: this.opts.skills,
    };
  }

  private async publishAdvert(): Promise<void> {
    if (!this.nc) return;
    const card = this.buildAgentCard();
    await publishJson(
      this.nc,
      DISCOVERY.advertise,
      makePubMsg(this.agentId, card),
      makeHeaders(this.agentId, "advertise", { "X-A2A-Op": "discovery/advertise" }),
    );
    // Durable mode keeps a mirrored copy in the JetStream discovery index so a
    // client can list live agents instantly instead of waiting out a heartbeat
    // window. Stale entries expire by TTL; stop() deletes ours outright.
    if (this.kvCards) {
      const entry: DiscoveryEntry = { card, ts: nowIso() };
      await this.dur("advert", () =>
        this.kvCards!.put(this.agentId, new TextEncoder().encode(JSON.stringify(entry))),
      );
    }
  }

  private onCardRequest(msg: Msg): void {
    if (!msg.reply) return;
    msg.respond(jc.encode(makePubMsg(this.agentId, this.buildAgentCard())));
  }

  // ------------------------------------------------------------------
  // RPC dispatch
  // ------------------------------------------------------------------

  private async onRpc(msg: Msg, err?: unknown): Promise<void> {
    if (err) return;
    let body: unknown;
    try {
      body = jc.decode(msg.data);
    } catch {
      this.replyError(msg, makeA2AError("INVALID_REQUEST", "body is not JSON"));
      return;
    }
    if (!isPubMsg(body)) {
      this.replyError(msg, makeA2AError("INVALID_REQUEST", "body is not a PubMsg envelope"));
      return;
    }

    const op = getHeader(msg, "X-A2A-Op") ?? "";
    switch (op) {
      case OP.sendMessage:
        await this.onSendMessage(msg, body as { payload: unknown }, false);
        return;
      case OP.sendStreamingMessage:
        await this.onSendMessage(msg, body as { payload: unknown }, true);
        return;
      case OP.getTask:
        this.onGetTask(msg, body as { payload: unknown });
        return;
      case OP.listTasks:
        this.onListTasks(msg, body as { payload: unknown });
        return;
      case OP.cancelTask:
        this.onCancelTask(msg, body as { payload: unknown });
        return;
      default:
        this.replyError(msg, makeA2AError("UNSUPPORTED_OPERATION", `unknown op "${op}"`));
    }
  }

  private replyError(msg: Msg, err: A2AError): void {
    if (!msg.reply) return;
    try {
      msg.respond(jc.encode(makePubMsg(this.agentId, err)));
    } catch {
      /* reply subject gone */
    }
  }

  // ------------------------------------------------------------------
  // message/send + message/stream
  // ------------------------------------------------------------------

  private async onSendMessage(msg: Msg, body: { payload: unknown }, streaming: boolean): Promise<void> {
    if (!this.handler) {
      this.replyError(msg, makeA2AError("UNSUPPORTED_OPERATION", "agent has no task handler"));
      return;
    }
    const req = body.payload as unknown as SendMessageRequest;
    const userMsg = req?.message;
    if (!userMsg || !Array.isArray(userMsg.parts)) {
      this.replyError(msg, makeA2AError("INVALID_REQUEST", "missing message/parts"));
      return;
    }

    const taskId = userMsg.taskId ?? uuid();
    const contextId = userMsg.contextId ?? uuid();
    const correlationId = getHeader(msg, HDR_CORRELATION_ID) ?? uuid();
    const replyTo = msg.reply;
    const returnImmediately = Boolean(req.configuration?.returnImmediately);

    const existing = this.tasks.get(taskId);
    if (existing && isTerminalState(existing.status.state)) {
      this.replyError(
        msg,
        makeA2AError("UNSUPPORTED_OPERATION", `task ${taskId} is in terminal state ${existing.status.state}`, existing),
      );
      return;
    }

    const task: Task = existing ?? {
      id: taskId,
      contextId,
      status: { state: "TASK_STATE_SUBMITTED", timestamp: nowIso() },
      history: [],
    };

    const recorded: Message = { ...userMsg, taskId, contextId };
    task.history = [...(task.history ?? []), recorded].slice(-100);
    if (!existing) this.tasks.set(taskId, task);
    this.pruneTasks();
    await this.persistTask(task);

    // ---- event plumbing -------------------------------------------------
    let seq = 0;
    const nextSeq = () => ++seq;

    const publishEvent = async (event: PubEventType, payload: unknown): Promise<void> => {
      if (!this.nc || !replyTo) return;
      await publishJson(
        this.nc,
        replyTo,
        makePubEvent(this.agentId, correlationId, taskId, nextSeq(), event, payload),
        makeHeaders(this.agentId, correlationId, { [HDR_TASK_ID]: taskId }),
      );
    };

    const broadcast = async (event: PubEventType, payload: unknown): Promise<void> => {
      if (!this.nc) return;
      await publishJson(
        this.nc,
        subjects(this.agentId).events,
        makePubEvent(this.agentId, correlationId, taskId, nextSeq(), event, payload),
        makeHeaders(this.agentId, correlationId, { [HDR_TASK_ID]: taskId }),
      );
    };

    const statusUpdate = async (
      state: Task["status"]["state"],
      message?: Message,
    ): Promise<void> => {
      // Cooperative cancel: a requested cancel converts the next update to
      // CANCELED unless the handler reached a terminal state first.
      if (this.cancelRequested.has(taskId) && !isTerminalState(state) && state !== "TASK_STATE_CANCELED") {
        state = "TASK_STATE_CANCELED";
        message = {
          messageId: uuid(),
          role: "ROLE_AGENT",
          parts: [{ text: "canceled by client request" }],
        };
        this.cancelRequested.delete(taskId);
      }
      const status = { state, ...(message ? { message } : {}), timestamp: nowIso() };
      task.status = status;
      await this.persistTask(task);
      const ev: TaskStatusUpdateEvent = { taskId, contextId, status };
      // Stream events only go to the reply subject in streaming mode; in
      // request/reply mode the single reply must stay reserved for the final
      // SendMessageResponse, otherwise nc.request() resolves on the first event.
      if (streaming) await publishEvent("status_update", ev);
      await broadcast("status_update", ev);
    };

    // ---- task context handed to the handler -----------------------------
    const ctx: TaskContext = {
      task,
      message: recorded,
      working: async (message?: string) => {
        await statusUpdate(
          "TASK_STATE_WORKING",
          message ? { messageId: uuid(), role: "ROLE_AGENT", parts: [{ text: message }] } : undefined,
        );
      },
      artifact: async (artifactId, parts, opts = {}) => {
        const ev: TaskArtifactUpdateEvent = {
          taskId,
          contextId,
          artifact: { artifactId, parts, ...(opts.name ? { name: opts.name } : {}) },
          ...(opts.append !== undefined ? { append: opts.append } : {}),
          ...(opts.lastChunk !== undefined ? { lastChunk: opts.lastChunk } : {}),
        };
        // Accumulate into the authoritative task so tasks/get and the final
        // SendMessageResponse reflect streamed artifacts.
        upsertArtifact(ev);
        await this.persistTask(task);
        if (streaming) await publishEvent("artifact_update", ev);
        await broadcast("artifact_update", ev);
      },
      complete: async (message?, artifacts?) => {
        if (artifacts?.length) {
          task.artifacts = [
            ...(task.artifacts ?? []),
            ...artifacts.map((a) => ({ artifactId: a.id, parts: a.parts, ...(a.name ? { name: a.name } : {}) })),
          ];
        }
        await statusUpdate(
          "TASK_STATE_COMPLETED",
          message ? { messageId: uuid(), role: "ROLE_AGENT", parts: [{ text: message }] } : undefined,
        );
      },
      fail: async (message: string) => {
        await statusUpdate("TASK_STATE_FAILED", {
          messageId: uuid(),
          role: "ROLE_AGENT",
          parts: [{ text: message }],
        });
      },
      cancelRequested: () => this.cancelRequested.has(taskId),
    };

    const upsertArtifact = (ev: TaskArtifactUpdateEvent): void => {
      task.artifacts = task.artifacts ?? [];
      const idx = task.artifacts.findIndex((a) => a.artifactId === ev.artifact.artifactId);
      if (idx === -1) {
        task.artifacts.push({ ...ev.artifact });
      } else if (ev.append) {
        const existing = task.artifacts[idx] as Artifact;
        task.artifacts[idx] = { ...existing, parts: [...existing.parts, ...ev.artifact.parts] };
      } else {
        task.artifacts[idx] = { ...ev.artifact }; // replace
      }
    };

    const respond = (payload: SendMessageResponse | A2AError): void => {
      if (!replyTo || !this.nc) return;
      try {
        this.nc.publish(replyTo, jc.encode(makePubMsg(this.agentId, payload)));
      } catch {
        /* reply subject gone */
      }
    };

    // ---- run the handler (lazy: reply strategy controls when it starts) --
    const runFn = async (): Promise<void> => {
      try {
        await statusUpdate("TASK_STATE_WORKING");
        const handler = this.handler as TaskHandler;
        const result = await handler(ctx);
        if (task.status.state === "TASK_STATE_WORKING" || task.status.state === "TASK_STATE_SUBMITTED") {
          if (result !== undefined) {
            const parts: Part[] = Array.isArray(result)
              ? result
              : [{ text: JSON.stringify(result), mediaType: "application/json" }];
            task.artifacts = [...(task.artifacts ?? []), { artifactId: uuid(), parts }];
            await publishEvent("artifact_update", {
              taskId,
              contextId,
              artifact: task.artifacts[task.artifacts.length - 1],
              lastChunk: true,
            });
          }
          await statusUpdate("TASK_STATE_COMPLETED");
        }
      } catch (err) {
        if (err instanceof TaskFailed && err.code !== "INTERNAL_ERROR") {
          await statusUpdate("TASK_STATE_FAILED", {
            messageId: uuid(),
            role: "ROLE_AGENT",
            parts: [{ text: err.message }],
          });
        } else {
          await statusUpdate("TASK_STATE_FAILED", {
            messageId: uuid(),
            role: "ROLE_AGENT",
            parts: [{ text: err instanceof Error ? err.message : String(err) }],
          });
        }
      }
    };

    // ---- reply strategies per mode ---------------------------------------
    if (!streaming && !returnImmediately) {
      await runFn();
      respond({ task });
    } else if (!streaming && returnImmediately) {
      respond({ task }); // submitted snapshot; processing continues
      await runFn();
      await broadcast("status_update", { taskId, contextId, status: task.status });
    } else if (streaming) {
      // Initial task snapshot MUST precede handler events; runFn is lazy so
      // ordering is guaranteed.
      await publishEvent("task", task);
      await runFn();
      await publishEvent("task", task);
    } else {
      // Non-streaming: no events were written to the reply subject.
      respond({ task });
    }
  }

  // ------------------------------------------------------------------
  // tasks/get, tasks/list, tasks/cancel
  // ------------------------------------------------------------------

  private onGetTask(msg: Msg, body: { payload: unknown }): void {
    const req = body.payload as unknown as GetTaskRequest;
    const task = this.tasks.get(req?.id ?? "");
    if (!task) {
      this.replyError(msg, makeA2AError("TASK_NOT_FOUND", `task ${req?.id} not found`));
      return;
    }
    if (msg.reply) msg.respond(jc.encode(makePubMsg(this.agentId, task)));
  }

  private onListTasks(msg: Msg, body: { payload: unknown }): void {
    const req = (body.payload ?? {}) as unknown as ListTasksRequest;
    let list = [...this.tasks.values()];
    if (req.contextId) list = list.filter((t) => t.contextId === req.contextId);
    if (req.status) list = list.filter((t) => t.status.state === req.status);
    const pageSize = Math.max(1, Math.min(req.pageSize ?? 50, 100));
    const total = list.length;
    const page = list.slice(0, pageSize);
    const response: ListTasksResponse = {
      tasks: page,
      nextPageToken: page.length < total ? String(page.length) : "",
      pageSize: page.length,
      totalSize: total,
    };
    if (msg.reply) msg.respond(jc.encode(makePubMsg(this.agentId, response)));
  }

  private onCancelTask(msg: Msg, body: { payload: unknown }): void {
    const req = body.payload as unknown as CancelTaskRequest;
    const task = this.tasks.get(req?.id ?? "");
    if (!task) {
      this.replyError(msg, makeA2AError("TASK_NOT_FOUND", `task ${req?.id} not found`));
      return;
    }
    if (isTerminalState(task.status.state)) {
      this.replyError(
        msg,
        makeA2AError("TASK_NOT_CANCELABLE", `task ${task.id} already ${task.status.state}`, task),
      );
      return;
    }
    this.cancelRequested.add(task.id);
    if (msg.reply) msg.respond(jc.encode(makePubMsg(this.agentId, task)));
  }

  // ------------------------------------------------------------------
  // internals
  // ------------------------------------------------------------------

  private pruneTasks(): void {
    if (this.tasks.size <= MAX_TASKS) return;
    const terminalFirst = [...this.tasks.entries()].sort((a, b) => {
      const at = a[1].status.state;
      const bt = b[1].status.state;
      const aTerm = isTerminalState(at) ? 0 : 1;
      const bTerm = isTerminalState(bt) ? 0 : 1;
      return aTerm - bTerm;
    });
    for (const [id] of terminalFirst.slice(0, this.tasks.size - MAX_TASKS)) {
      this.tasks.delete(id);
      this.cancelRequested.delete(id);
      if (this.kvTasks) void this.dur("prune", () => this.kvTasks!.delete(id));
    }
  }
}

/** Prefix used to namespace subjects (exported for client parity). */
export const SUBJECT_ROOT = SUBJECT_PREFIX;
