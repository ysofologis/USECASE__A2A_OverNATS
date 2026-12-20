import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  buildTurnArgs,
  parseTurnEnvelope,
  runHermesTurn,
  startHermesTurn,
  HermesTurnError,
} from "../hermes.js";
import { promptOf } from "../agent.js";
import type { Part } from "a2a-nats-binding";

// ---------------------------------------------------------------------------
// argv construction: these are the only flags the adapter assumes exist.
// All verified against `hermes chat --help` + live probes (2026-12-20).
// ---------------------------------------------------------------------------

test("buildTurnArgs uses the verified hermes chat flags", () => {
  const args = buildTurnArgs({
    message: "hello",
    sessionId: "local-abc123",
    model: "openrouter/glm-flash-latest",
    maxTurns: 4,
  });
  assert.deepEqual(args, [
    "chat",
    "--query-file",
    "-",
    "--format",
    "stream-json",
    "--source",
    "tool",
    "--resume",
    "local-abc123",
    "--model",
    "openrouter/glm-flash-latest",
    "--max-turns",
    "4",
  ]);
});

test("buildTurnArgs omits optional flags that were not set", () => {
  const args = buildTurnArgs({ message: "hi" });
  assert.deepEqual(args, ["chat", "--query-file", "-", "--format", "stream-json", "--source", "tool"]);
});

// ---------------------------------------------------------------------------
// Envelope parsing (shapes captured live from `hermes chat --format stream-json`)
// ---------------------------------------------------------------------------

const RESULT_EVENT = {
  type: "result",
  session_id: "local-5453b6932cd63b6fba32d0f900acf87d6b4179a257278b788af6cee95d7733fc",
  exit_code: 0,
  text: "PONG",
  tokens: { input: 14816, output: 4, total: 14820, cache_read: 0, cache_write: 0 },
  duration_ms: 3445,
};

test("parseTurnEnvelope reads a success stream", () => {
  const stdout = [
    JSON.stringify({ type: "system", subtype: "init", model: "", session_id: "" }),
    JSON.stringify({ type: "text", text: "PONG" }),
    JSON.stringify(RESULT_EVENT),
  ].join("\n");
  const result = parseTurnEnvelope(stdout);
  assert.equal(result.text, "PONG");
  assert.equal(result.sessionId, RESULT_EVENT.session_id);
  assert.equal(result.durationMs, 3445);
  assert.equal(result.exitCode, 0);
  assert.deepEqual(result.tokens, RESULT_EVENT.tokens);
});

test("parseTurnEnvelope falls back to text events when the result has no text", () => {
  const stdout = [
    JSON.stringify({ type: "text", text: "part one" }),
    JSON.stringify({ type: "text", text: "part two" }),
    JSON.stringify({ type: "result", session_id: "s1", exit_code: 0, text: "" }),
  ].join("\n");
  assert.equal(parseTurnEnvelope(stdout).text, "part one\n\npart two");
});

test("parseTurnEnvelope treats result exit_code != 0 as a status failure", () => {
  // Live-probed shape: the PROCESS exits 0, the result event says exit_code 2.
  const stdout =
    "hermes chat: error: some flag problem\n" +
    JSON.stringify({
      type: "result",
      session_id: "",
      exit_code: 2,
      text: "",
      duration_ms: 1,
      error: "Unsupported gateway CLI options: --run-budget.",
    });
  assert.throws(
    () => parseTurnEnvelope(stdout),
    (err: unknown) =>
      err instanceof HermesTurnError &&
      err.kind === "status" &&
      err.message.includes("Unsupported gateway CLI options"),
  );
});

test("parseTurnEnvelope rejects a stream with no result event", () => {
  assert.throws(
    () => parseTurnEnvelope("bash: hermes: command not found"),
    (err: unknown) => err instanceof HermesTurnError && err.kind === "envelope",
  );
});

test("parseTurnEnvelope tolerates non-JSON noise between events", () => {
  const stdout = `banner line\n${JSON.stringify(RESULT_EVENT)}\nSession: local-…\n`;
  assert.equal(parseTurnEnvelope(stdout).text, "PONG");
});

// ---------------------------------------------------------------------------
// Prompt flattening
// ---------------------------------------------------------------------------

test("promptOf renders text, data and file parts", () => {
  const parts: Part[] = [
    { text: "please review" },
    { data: { findings: ["a", "b"] }, mediaType: "application/json" },
    { url: "https://example.test/spec.pdf", filename: "spec.pdf" },
    { raw: "base64…", mediaType: "image/png", filename: "shot.png" },
  ];
  const prompt = promptOf(parts);
  assert.match(prompt, /please review/);
  assert.match(prompt, /```json\n\{\n {2}"findings"/);
  assert.match(prompt, /\[file spec\.pdf: https:\/\/example\.test\/spec\.pdf\]/);
  assert.match(prompt, /\[inline image\/png attachment: shot\.png\]/);
});

test("promptOf returns empty string for empty or unusable parts", () => {
  assert.equal(promptOf([]), "");
  assert.equal(promptOf([{ metadata: { note: "no payload" } }]), "");
});

// ---------------------------------------------------------------------------
// Process handling, driven by a fake hermes binary
// ---------------------------------------------------------------------------

/** Write an executable stand-in for the hermes CLI; returns its path. */
function fakeHermes(body: string): string {
  const dir = mkdtempSync(join(tmpdir(), "a2a-hermes-fake-"));
  const path = join(dir, "hermes");
  writeFileSync(path, `#!/usr/bin/env node\n${body}\n`);
  chmodSync(path, 0o755);
  return path;
}

const okLine = (text: string, sessionId = "local-fake") =>
  JSON.stringify({ type: "result", session_id: sessionId, exit_code: 0, text });

test("runHermesTurn pipes the prompt to stdin and parses the reply", async () => {
  const bin = fakeHermes(`
    let input = "";
    process.stdin.setEncoding("utf8");
    process.stdin.on("data", (c) => (input += c));
    process.stdin.on("end", () => {
      console.log(JSON.stringify({ type: "result", session_id: "local-fake", exit_code: 0, text: "echo:" + input.trim() }));
    });
  `);
  const result = await runHermesTurn({ message: "ping ", bin });
  assert.equal(result.text, "echo:ping");
  assert.equal(result.sessionId, "local-fake");
});

test("runHermesTurn reports result exit_code != 0 as a status failure", async () => {
  const bin = fakeHermes(`
    console.log(JSON.stringify({ type: "result", session_id: "", exit_code: 2, error: "Unsupported gateway CLI options: --run-budget." }));
  `);
  await assert.rejects(
    runHermesTurn({ message: "x", bin }),
    (err: unknown) =>
      err instanceof HermesTurnError && err.kind === "status" && err.exitCode === 2,
  );
});

test("runHermesTurn reports a non-zero exit as an exit failure", async () => {
  const bin = fakeHermes(`console.error("boom from cli"); process.exit(3);`);
  await assert.rejects(
    runHermesTurn({ message: "x", bin }),
    (err: unknown) => err instanceof HermesTurnError && err.kind === "exit" && err.exitCode === 3,
  );
});

test("a missing binary surfaces as a spawn failure, not an unhandled error", async () => {
  await assert.rejects(
    runHermesTurn({ message: "x", bin: "/nonexistent/hermes-binary" }),
    (err: unknown) => err instanceof HermesTurnError && err.kind === "spawn",
  );
});

test("the watchdog kills a wedged turn", async () => {
  const bin = fakeHermes(`setTimeout(() => console.log("too late"), 10_000);`);
  await assert.rejects(
    runHermesTurn({ message: "x", bin, timeoutSec: 0.1, killGraceMs: 100 }),
    (err: unknown) => err instanceof HermesTurnError && err.kind === "timeout",
  );
});

test("kill() cancels a running turn", async () => {
  const bin = fakeHermes(`setTimeout(() => console.log("never"), 10_000);`);
  const turn = startHermesTurn({ message: "x", bin });
  turn.kill();
  await assert.rejects(
    turn.result,
    (err: unknown) => err instanceof HermesTurnError && err.kind === "killed",
  );
});
