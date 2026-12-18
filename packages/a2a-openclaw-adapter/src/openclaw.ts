/**
 * Headless OpenClaw turn runner.
 *
 * Every A2A task served by this adapter is exactly one OpenClaw agent turn,
 * driven through the real CLI (the gateway HTTP API is deliberately not
 * assumed):
 *
 *   openclaw agent --agent <id> --json --session-key <key> --message-file -
 *
 * Two output shapes were observed against OpenClaw 2026.12.14 and both are
 * handled here:
 *
 *   success  { runId, status: "ok", summary, result: { payloads: [{ text, mediaUrl }], meta } }
 *   failure  <plain-text error line>
 *            { ok: false, runId, origin, error: { type, message } }
 *
 * The prompt travels over stdin (`--message-file -`), so message size and
 * shell quoting are not a concern; the CLI caps it at 4 MiB.
 */
import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";

/** Executable name; override with `bin` when openclaw is not on PATH. */
export const DEFAULT_OPENCLAW_BIN = "openclaw";

/** `openclaw agent --thinking` levels (CLI help, 2026.12.14). */
export type OpenClawThinking =
  | "off"
  | "minimal"
  | "low"
  | "medium"
  | "high"
  | "xhigh"
  | "adaptive"
  | "max";

export interface OpenClawTurnOptions {
  /** OpenClaw agent id as listed by `openclaw agents list`. */
  openclawAgent: string;
  /** Prompt for this turn. */
  message: string;
  /** Explicit session key, e.g. `agent:researcher:a2a-<contextId>`. */
  sessionKey?: string;
  /** `provider/model` override for this run. */
  model?: string;
  thinking?: OpenClawThinking;
  /** Per-attempt deadline passed to the CLI, in seconds. */
  timeoutSec?: number;
  /** CLI binary name or path. */
  bin?: string;
  /** Environment for the child process (defaults to process.env). */
  env?: NodeJS.ProcessEnv;
  /**
   * Extra seconds the watchdog waits past `timeoutSec` before SIGKILL, so the
   * CLI's own timeout path wins. Tests shorten it; production leaves the default.
   */
  killGraceMs?: number;
}

export interface OpenClawPayload {
  text?: string;
  mediaUrl?: string | null;
}

/** The parts of the CLI envelope this adapter needs. */
export interface OpenClawTurnResult {
  /** All text payloads joined with a blank line (usually one). */
  text: string;
  payloads: OpenClawPayload[];
  runId?: string;
  model?: string;
  sessionId?: string;
  sessionKey?: string;
  durationMs?: number;
  aborted?: boolean;
}

export type OpenClawTurnFailureKind =
  | "spawn"
  | "exit"
  | "timeout"
  | "killed"
  | "envelope"
  | "status";

export class OpenClawTurnError extends Error {
  readonly kind: OpenClawTurnFailureKind;
  readonly exitCode: number | null;
  /** Last part of stderr — enough to act on, short enough to put in a Task. */
  readonly detail: string;

  constructor(
    kind: OpenClawTurnFailureKind,
    message: string,
    opts: { exitCode?: number | null; detail?: string; cause?: unknown } = {},
  ) {
    super(message, opts.cause !== undefined ? { cause: opts.cause } : undefined);
    this.name = "OpenClawTurnError";
    this.kind = kind;
    this.exitCode = opts.exitCode ?? null;
    this.detail = opts.detail ?? "";
  }
}

/**
 * Build the CLI argv for one turn. Exported so the flags the adapter depends
 * on are visible (and tested) in one place.
 */
export function buildTurnArgs(opts: OpenClawTurnOptions): string[] {
  const args = ["agent", "--agent", opts.openclawAgent, "--json", "--message-file", "-"];
  if (opts.sessionKey) args.push("--session-key", opts.sessionKey);
  if (opts.model) args.push("--model", opts.model);
  if (opts.thinking) args.push("--thinking", opts.thinking);
  if (opts.timeoutSec !== undefined) args.push("--timeout", String(opts.timeoutSec));
  return args;
}

/**
 * Pull the first JSON object out of CLI output. `openclaw agent --json` prints
 * the envelope, but an error path may prefix a human-readable line, so scanning
 * is required. Brace counting is string/escape aware because the envelope
 * contains prompt text with braces.
 */
export function extractJsonObject(text: string): string | undefined {
  const start = text.indexOf("{");
  if (start === -1) return undefined;
  let depth = 0;
  let inString = false;
  let escaped = false;
  for (let i = start; i < text.length; i++) {
    const ch = text[i]!;
    if (inString) {
      if (escaped) escaped = false;
      else if (ch === "\\") escaped = true;
      else if (ch === '"') inString = false;
      continue;
    }
    if (ch === '"') inString = true;
    else if (ch === "{") depth++;
    else if (ch === "}") {
      depth--;
      if (depth === 0) return text.slice(start, i + 1);
    }
  }
  return undefined;
}

type Envelope = {
  ok?: boolean;
  status?: string;
  summary?: string;
  runId?: string;
  error?: { type?: string; message?: string };
  result?: {
    payloads?: OpenClawPayload[];
    meta?: {
      durationMs?: number;
      aborted?: boolean;
      agentMeta?: { sessionId?: string; sessionKey?: string; model?: string; provider?: string; sessionFile?: string };
      systemPromptReport?: { sessionKey?: string; model?: string };
    };
  };
};

/** Turn the CLI's stdout into a result, or an OpenClawTurnError. */
export function parseTurnEnvelope(stdout: string): OpenClawTurnResult {
  const raw = extractJsonObject(stdout);
  if (!raw) {
    throw new OpenClawTurnError(
      "envelope",
      "openclaw produced no JSON envelope",
      { detail: stdout.slice(-500) },
    );
  }
  let env: Envelope;
  try {
    env = JSON.parse(raw) as Envelope;
  } catch (err) {
    throw new OpenClawTurnError("envelope", "openclaw envelope is not valid JSON", { cause: err });
  }

  if (env.ok === false || (env.status !== undefined && env.status !== "ok")) {
    const message =
      env.error?.message ??
      env.summary ??
      `openclaw turn did not complete (status=${env.status ?? "unknown"})`;
    throw new OpenClawTurnError("status", `openclaw: ${message}`, { detail: env.error?.type ?? "" });
  }

  const payloads = env.result?.payloads ?? [];
  const meta = env.result?.meta ?? {};
  const agentMeta = meta.agentMeta ?? {};
  return {
    text: payloads
      .map((p) => p.text)
      .filter((t): t is string => typeof t === "string" && t.length > 0)
      .join("\n\n"),
    payloads,
    ...(env.runId !== undefined ? { runId: env.runId } : {}),
    ...(agentMeta.model ?? meta.systemPromptReport?.model
      ? { model: agentMeta.model ?? meta.systemPromptReport?.model }
      : {}),
    ...(agentMeta.sessionId !== undefined ? { sessionId: agentMeta.sessionId } : {}),
    ...(agentMeta.sessionKey ?? meta.systemPromptReport?.sessionKey
      ? { sessionKey: agentMeta.sessionKey ?? meta.systemPromptReport?.sessionKey }
      : {}),
    ...(meta.durationMs !== undefined ? { durationMs: meta.durationMs } : {}),
    ...(meta.aborted !== undefined ? { aborted: meta.aborted } : {}),
  };
}

/** A running turn: await `result`, or `kill()` it (cancel / shutdown). */
export interface OpenClawTurnHandle {
  /** The child process, absent when the binary could not even be spawned. */
  child?: ChildProcess;
  result: Promise<OpenClawTurnResult>;
  kill(signal?: NodeJS.Signals): void;
}

/**
 * Start one OpenClaw turn. Resolves with the parsed envelope; rejects with
 * `OpenClawTurnError` of kind `spawn` | `exit` | `status` | `timeout` | `killed`.
 */
export function startOpenClawTurn(opts: OpenClawTurnOptions): OpenClawTurnHandle {
  const bin = opts.bin ?? DEFAULT_OPENCLAW_BIN;
  const args = buildTurnArgs(opts);

  // A missing binary surfaces as an 'error' event, not a throw; the close
  // handler below turns spawnError into an OpenClawTurnError.
  const child = spawn(bin, args, {
    stdio: ["pipe", "pipe", "pipe"],
    ...(opts.env ? { env: opts.env } : {}),
  });

  let killed = false;
  let timedOut = false;
  let stdout = "";
  let stderr = "";
  const spawnError: { error?: Error } = {};

  child.stdout?.setEncoding("utf8");
  child.stderr?.setEncoding("utf8");
  child.stdout?.on("data", (chunk: string) => (stdout += chunk));
  child.stderr?.on("data", (chunk: string) => (stderr += chunk));
  child.on("error", (err) => (spawnError.error = err));

  // The CLI enforces --timeout itself; this watchdog only catches a wedged
  // process that never returns, so it fires after a grace period.
  let timer: NodeJS.Timeout | undefined;
  if (opts.timeoutSec !== undefined) {
    const grace = opts.killGraceMs ?? KILL_GRACE_MS;
    timer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGKILL");
    }, opts.timeoutSec * 1000 + grace);
    timer.unref?.();
  }

  // If the CLI died before reading the prompt, the write fails with EPIPE; that
  // is not an error worth surfacing — the exit-envelope path already covers it.
  child.stdin?.on("error", () => {});
  child.stdin?.write(opts.message);
  child.stdin?.end();

  const result = new Promise<OpenClawTurnResult>((resolve, reject) => {
    child.on("close", (code) => {
      if (timer) clearTimeout(timer);
      if (spawnError.error) {
        reject(
          new OpenClawTurnError(
            "spawn",
            `failed to run ${bin}: ${spawnError.error.message}`,
            { cause: spawnError.error },
          ),
        );
        return;
      }
      if (killed) {
        reject(new OpenClawTurnError("killed", "openclaw turn was canceled", { exitCode: code }));
        return;
      }
      if (timedOut) {
        reject(
          new OpenClawTurnError(
            "timeout",
            `openclaw turn exceeded ${opts.timeoutSec}s watchdog`,
            { exitCode: code },
          ),
        );
        return;
      }
      try {
        // A non-zero exit may still carry a usable envelope; parse first so the
        // agent-facing failure message comes from OpenClaw, not from a stack.
        resolve(parseTurnEnvelope(stdout));
      } catch (err) {
        if (code !== 0 && !(err instanceof OpenClawTurnError && err.kind === "status")) {
          reject(
            new OpenClawTurnError(
              "exit",
              `openclaw exited with code ${code}`,
              { exitCode: code, detail: (stderr || stdout).slice(-500), cause: err },
            ),
          );
        } else {
          reject(err);
        }
      }
    });
  });

  return {
    child,
    result,
    kill: (signal: NodeJS.Signals = "SIGTERM") => {
      killed = true;
      child.kill(signal);
    },
  };
}

/** Convenience wrapper for callers that never cancel. */
export async function runOpenClawTurn(opts: OpenClawTurnOptions): Promise<OpenClawTurnResult> {
  return startOpenClawTurn(opts).result;
}

/** Grace period between the CLI's own timeout and our kill switch. */
export const KILL_GRACE_MS = 15_000;
