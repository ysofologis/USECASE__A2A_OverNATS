/**
 * Shared runner for "one CLI process per A2A task" adapters (OpenClaw, Hermes).
 *
 * An adapter maps an A2A task onto a single headless turn of a local agent CLI:
 * the prompt travels over stdin, stdout carries the CLI's machine-readable
 * output, and the adapter parses it into its own turn result. This module owns
 * the process plumbing both adapters share — spawn, stdin write, stdout/stderr
 * capture, the wedged-process watchdog, cooperative kill and the failure
 * taxonomy (spawn | exit | timeout | killed | envelope | status) — while each
 * adapter keeps its own envelope parser and error class.
 */
import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";

export type CliTurnFailureKind =
  | "spawn"
  | "exit"
  | "timeout"
  | "killed"
  | "envelope"
  | "status";

/** The error contract an adapter's turn error must satisfy. */
export interface CliTurnErrorLike extends Error {
  readonly kind: CliTurnFailureKind;
  readonly exitCode: number | null;
  readonly detail: string;
}

export type CliTurnErrorFactory = (
  kind: CliTurnFailureKind,
  message: string,
  opts?: { exitCode?: number | null; detail?: string; cause?: unknown },
) => CliTurnErrorLike;

export interface CliTurnSpec<T> {
  /** CLI binary name or path (used in error messages and for the spawn). */
  bin: string;
  /** Full argv, including any subcommand. */
  args: string[];
  /** Prompt written to the child's stdin, then closed. */
  message: string;
  /** Adapter error constructor (OpenClawTurnError, HermesTurnError, …). */
  makeError: CliTurnErrorFactory;
  /** Turn stdout into a result; throw kind "envelope" | "status" on bad output. */
  parse: (stdout: string) => T;
  /** Watchdog deadline in seconds (unset = run unbounded). */
  timeoutSec?: number;
  /** Extra seconds past `timeoutSec` before SIGKILL (tests shorten it). */
  killGraceMs?: number;
  /** Environment for the child process (defaults to process.env). */
  env?: NodeJS.ProcessEnv;
}

/** A running turn: await `result`, or `kill()` it (cancel / shutdown). */
export interface CliTurnHandle<T> {
  /** The child process, absent when the binary could not even be spawned. */
  child?: ChildProcess;
  result: Promise<T>;
  kill(signal?: NodeJS.Signals): void;
}

/**
 * Start one CLI turn. Resolves with `parse(stdout)`; rejects with the
 * adapter error of kind `spawn` | `exit` | `status` | `timeout` | `killed`.
 */
export function startCliTurn<T>(spec: CliTurnSpec<T>): CliTurnHandle<T> {
  const { bin, args, message, makeError, parse } = spec;

  // A missing binary surfaces as an 'error' event, not a throw; the close
  // handler below turns spawnError into the adapter's spawn error.
  const child = spawn(bin, args, {
    stdio: ["pipe", "pipe", "pipe"],
    ...(spec.env ? { env: spec.env } : {}),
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

  // The CLI is expected to enforce its own deadline; this watchdog only catches
  // a wedged process that never returns, so it fires after a grace period.
  let timer: NodeJS.Timeout | undefined;
  if (spec.timeoutSec !== undefined) {
    const grace = spec.killGraceMs ?? KILL_GRACE_MS;
    timer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGKILL");
    }, spec.timeoutSec * 1000 + grace);
    timer.unref?.();
  }

  // If the CLI died before reading the prompt, the write fails with EPIPE; that
  // is not an error worth surfacing — the exit path already covers it.
  child.stdin?.on("error", () => {});
  child.stdin?.write(message);
  child.stdin?.end();

  const result = new Promise<T>((resolve, reject) => {
    child.on("close", (code) => {
      if (timer) clearTimeout(timer);
      if (spawnError.error) {
        reject(makeError("spawn", `failed to run ${bin}: ${spawnError.error.message}`, { cause: spawnError.error }));
        return;
      }
      if (killed) {
        reject(makeError("killed", `${bin} turn was canceled`, { exitCode: code }));
        return;
      }
      if (timedOut) {
        reject(
          makeError("timeout", `${bin} turn exceeded ${spec.timeoutSec}s watchdog`, { exitCode: code }),
        );
        return;
      }
      try {
        // A non-zero exit may still carry a usable envelope; parse first so the
        // agent-facing failure message comes from the CLI, not from a stack.
        resolve(parse(stdout));
      } catch (err) {
        const isStatus = (err as Partial<CliTurnErrorLike>)?.kind === "status";
        if (code !== 0 && !isStatus) {
          reject(
            makeError("exit", `${bin} exited with code ${code}`, {
              exitCode: code,
              detail: (stderr || stdout).slice(-500),
              cause: err,
            }),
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

/** Grace period between the CLI's own timeout and our kill switch. */
export const KILL_GRACE_MS = 15_000;
