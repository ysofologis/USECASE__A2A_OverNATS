/**
 * Headless Hermes turn runner.
 *
 * Every A2A task served by this adapter is exactly one `hermes chat` turn,
 * driven through the real CLI:
 *
 *   hermes chat --query-file - --format stream-json --source tool [--resume <id>]
 *
 * CLI surface verified against `hermes chat --help` and live probes
 * (Hermes Agent, hermes-generalist profile, 2026-12-20):
 *
 *   --query-file -     read the prompt from stdin (no shell quoting concerns)
 *   --format stream-json  newline-delimited JSON events, implies --quiet:
 *                      {"type":"system",…} / {"type":"text",…} / final
 *                      {"type":"result","session_id","exit_code","text",
 *                       "tokens","duration_ms","error"?}
 *   --resume <id>      resume a session by its opaque id (continuity)
 *   --model <m>        model override for this turn
 *   --max-turns <n>    bound tool-calling iterations
 *   --source tool      keeps adapter-driven turns out of user session lists
 *
 * Two live-probed behaviours shape the parsing:
 *   - on gateway/provider errors the PROCESS still exits 0, but the result
 *     event carries `exit_code: 2` and an `error` string — the parser treats
 *     that as a status failure;
 *   - `--run-budget` is rejected by some gateway providers ("use
 *     agent.run_budget_seconds in config.yaml"), so the adapter relies on its
 *     own watchdog instead of a CLI-side deadline.
 */
import { startCliTurn, type CliTurnErrorFactory, type CliTurnHandle } from "a2a-nats-client";

/** Executable name; override with `bin` when hermes is not on PATH. */
export const DEFAULT_HERMES_BIN = "hermes";

export interface HermesTurnOptions {
  /** Prompt for this turn. */
  message: string;
  /** Resume this Hermes session id (continuity across turns in one context). */
  sessionId?: string;
  /** Model override (`provider/model`) for this run. */
  model?: string;
  /** Cap on tool-calling iterations (`--max-turns`). */
  maxTurns?: number;
  /**
   * Watchdog deadline in seconds. Hermes has no per-turn CLI deadline that all
   * providers accept, so this maps to our kill switch only.
   */
  timeoutSec?: number;
  /** CLI binary name or path. */
  bin?: string;
  /** Environment for the child process (defaults to process.env). */
  env?: NodeJS.ProcessEnv;
  /** Extra seconds past `timeoutSec` before SIGKILL. Tests shorten it. */
  killGraceMs?: number;
}

/** The parts of the JSONL stream this adapter needs. */
export interface HermesTurnResult {
  text: string;
  /** Opaque session id from the result event — pass back via `sessionId`. */
  sessionId?: string;
  durationMs?: number;
  tokens?: { input: number; output: number; total: number };
  exitCode?: number;
}

export type HermesTurnFailureKind =
  | "spawn"
  | "exit"
  | "timeout"
  | "killed"
  | "envelope"
  | "status";

export class HermesTurnError extends Error {
  readonly kind: HermesTurnFailureKind;
  readonly exitCode: number | null;
  /** Last part of stderr — enough to act on, short enough to put in a Task. */
  readonly detail: string;

  constructor(
    kind: HermesTurnFailureKind,
    message: string,
    opts: { exitCode?: number | null; detail?: string; cause?: unknown } = {},
  ) {
    super(message, opts.cause !== undefined ? { cause: opts.cause } : undefined);
    this.name = "HermesTurnError";
    this.kind = kind;
    this.exitCode = opts.exitCode ?? null;
    this.detail = opts.detail ?? "";
  }
}

const makeError: CliTurnErrorFactory = (kind, message, opts = {}) =>
  new HermesTurnError(kind, message, opts);

/**
 * Build the CLI argv for one turn. Exported so the flags the adapter depends
 * on are visible (and tested) in one place. All of them are verified against
 * `hermes chat --help`; see the module comment for the live probes.
 */
export function buildTurnArgs(opts: HermesTurnOptions): string[] {
  const args = [
    "chat",
    "--query-file",
    "-",
    "--format",
    "stream-json",
    "--source",
    "tool",
  ];
  if (opts.sessionId) args.push("--resume", opts.sessionId);
  if (opts.model) args.push("--model", opts.model);
  if (opts.maxTurns !== undefined) args.push("--max-turns", String(opts.maxTurns));
  return args;
}

/** One line of the `--format stream-json` stream. */
type StreamEvent = {
  type?: string;
  text?: string;
  session_id?: string;
  exit_code?: number;
  error?: string;
  duration_ms?: number;
  tokens?: { input: number; output: number; total: number };
};

/**
 * Parse a `--format stream-json` stream: newline-delimited JSON events. The
 * final `{"type":"result",…}` event is authoritative — its `text`, `session_id`
 * and `exit_code`. `{"type":"text"}` events are only a fallback when the result
 * carries no text.
 */
export function parseTurnEnvelope(stdout: string): HermesTurnResult {
  const events: StreamEvent[] = [];
  for (const line of stdout.split("\n")) {
    const trimmed = line.trim();
    if (!trimmed.startsWith("{")) continue;
    try {
      events.push(JSON.parse(trimmed) as StreamEvent);
    } catch {
      // Non-JSON noise between events (banners, warnings) is ignored — the
      // result event is what matters.
    }
  }
  const result = [...events].reverse().find((e) => e.type === "result");
  if (!result) {
    throw new HermesTurnError("envelope", "hermes produced no result event", {
      detail: stdout.slice(-500),
    });
  }
  if ((result.exit_code ?? 0) !== 0) {
    // Live probe: the process can exit 0 while the result event says exit_code
    // 2 with an error string (e.g. unsupported gateway CLI option).
    const message = result.error ?? `hermes turn did not complete (exit_code=${result.exit_code})`;
    throw new HermesTurnError("status", `hermes: ${message}`, { exitCode: result.exit_code ?? null });
  }

  const textEvents = events
    .filter((e) => e.type === "text" && typeof e.text === "string")
    .map((e) => e.text!);
  const text = (result.text ?? "").trim() || textEvents.join("\n\n").trim();
  return {
    text,
    ...(result.session_id ? { sessionId: result.session_id } : {}),
    ...(result.duration_ms !== undefined ? { durationMs: result.duration_ms } : {}),
    ...(result.tokens !== undefined ? { tokens: result.tokens } : {}),
    ...(result.exit_code !== undefined ? { exitCode: result.exit_code } : {}),
  };
}

/** A running turn: await `result`, or `kill()` it (cancel / shutdown). */
export type HermesTurnHandle = CliTurnHandle<HermesTurnResult>;

/**
 * Start one Hermes turn. Resolves with the parsed result; rejects with
 * `HermesTurnError` of kind `spawn` | `exit` | `status` | `timeout` | `killed`.
 */
export function startHermesTurn(opts: HermesTurnOptions): HermesTurnHandle {
  return startCliTurn({
    bin: opts.bin ?? DEFAULT_HERMES_BIN,
    args: buildTurnArgs(opts),
    message: opts.message,
    makeError,
    parse: parseTurnEnvelope,
    ...(opts.timeoutSec !== undefined ? { timeoutSec: opts.timeoutSec } : {}),
    ...(opts.killGraceMs !== undefined ? { killGraceMs: opts.killGraceMs } : {}),
    ...(opts.env ? { env: opts.env } : {}),
  });
}

/** Convenience wrapper for callers that never cancel. */
export async function runHermesTurn(opts: HermesTurnOptions): Promise<HermesTurnResult> {
  return startHermesTurn(opts).result;
}

/** Grace period between the CLI's own timeout and our kill switch. */
export { KILL_GRACE_MS } from "a2a-nats-client";
