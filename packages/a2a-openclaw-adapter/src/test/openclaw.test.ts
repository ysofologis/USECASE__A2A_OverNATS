import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  buildTurnArgs,
  extractJsonObject,
  parseTurnEnvelope,
  runOpenClawTurn,
  startOpenClawTurn,
  OpenClawTurnError,
} from "../openclaw.js";
import { promptOf, sessionKeyFor } from "../agent.js";
import type { Part } from "a2a-nats-binding";

// ---------------------------------------------------------------------------
// argv construction: these are the only flags the adapter assumes exist.
// ---------------------------------------------------------------------------

test("buildTurnArgs uses the verified openclaw agent flags", () => {
  const args = buildTurnArgs({
    openclawAgent: "researcher",
    message: "hello",
    sessionKey: "agent:researcher:a2a-abc",
    model: "bifrost/deepseek/deepseek-flash",
    thinking: "low",
    timeoutSec: 90,
  });
  assert.deepEqual(args, [
    "agent",
    "--agent",
    "researcher",
    "--json",
    "--message-file",
    "-",
    "--session-key",
    "agent:researcher:a2a-abc",
    "--model",
    "bifrost/deepseek/deepseek-flash",
    "--thinking",
    "low",
    "--timeout",
    "90",
  ]);
});

test("buildTurnArgs omits optional flags that were not set", () => {
  const args = buildTurnArgs({ openclawAgent: "generalist", message: "hi" });
  assert.deepEqual(args, ["agent", "--agent", "generalist", "--json", "--message-file", "-"]);
});

// ---------------------------------------------------------------------------
// Envelope parsing (shapes captured from OpenClaw 2026.12.14)
// ---------------------------------------------------------------------------

const OK_ENVELOPE = JSON.stringify({
  runId: "fd636fa5-7b25-4fff-b793-c006fe2ee7ef",
  status: "ok",
  summary: "completed",
  result: {
    payloads: [{ text: "PONG", mediaUrl: null }],
    meta: {
      durationMs: 3782,
      aborted: false,
      agentMeta: {
        sessionId: "b48eabf1-53b0-430d-b955-ccf21613054a",
        sessionKey: "agent:generalist:a2a-probe-1",
        model: "deepseek/deepseek-flash",
        provider: "bifrost",
      },
    },
  },
});

test("parseTurnEnvelope reads a success envelope", () => {
  const result = parseTurnEnvelope(OK_ENVELOPE);
  assert.equal(result.text, "PONG");
  assert.equal(result.runId, "fd636fa5-7b25-4fff-b793-c006fe2ee7ef");
  assert.equal(result.durationMs, 3782);
  assert.equal(result.sessionId, "b48eabf1-53b0-430d-b955-ccf21613054a");
  assert.equal(result.sessionKey, "agent:generalist:a2a-probe-1");
  assert.equal(result.model, "deepseek/deepseek-flash");
  assert.equal(result.aborted, false);
});

test("parseTurnEnvelope reads the failure envelope (error line before JSON)", () => {
  const stdout =
    'Selected auth profile "litellm:setup-x" is unavailable. | selected_auth_profile_unavailable\n' +
    JSON.stringify({
      ok: false,
      runId: "55054933-e234-440b-adbb-2cae3709c2e0",
      origin: "gateway",
      error: { type: "cli_error", message: "Selected auth profile is unavailable." },
    });
  assert.throws(
    () => parseTurnEnvelope(stdout),
    (err: unknown) =>
      err instanceof OpenClawTurnError &&
      err.kind === "status" &&
      err.message.includes("Selected auth profile is unavailable."),
  );
});

test("parseTurnEnvelope rejects output with no JSON at all", () => {
  assert.throws(
    () => parseTurnEnvelope("bash: openclaw: command not found"),
    (err: unknown) => err instanceof OpenClawTurnError && err.kind === "envelope",
  );
});

test("parseTurnEnvelope joins several text payloads", () => {
  const out = parseTurnEnvelope(
    JSON.stringify({
      status: "ok",
      result: { payloads: [{ text: "part one" }, { text: "part two" }, { mediaUrl: "file:///x" }] },
    }),
  );
  assert.equal(out.text, "part one\n\npart two");
  assert.equal(out.payloads.length, 3);
});

test("extractJsonObject counts braces inside strings and escapes", () => {
  const json = '{"text": "a { brace } and \\" an escaped quote", "n": {"deep": true}} trailing';
  assert.equal(extractJsonObject(`noise ${json}`), '{"text": "a { brace } and \\" an escaped quote", "n": {"deep": true}}');
  assert.equal(extractJsonObject("no object here"), undefined);
});

// ---------------------------------------------------------------------------
// Prompt flattening + session mapping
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

test("sessionKeyFor clamps the context id to a safe token", () => {
  assert.equal(sessionKeyFor("researcher", "9966903B/XYZ!"), "agent:researcher:a2a-9966903b-xyz-");
  assert.equal(sessionKeyFor("researcher", undefined), "agent:researcher:a2a-ephemeral");
  assert.ok(sessionKeyFor("researcher", "z".repeat(200)).length <= "agent:researcher:a2a-".length + 48);
});

// ---------------------------------------------------------------------------
// Process handling, driven by a fake openclaw binary
// ---------------------------------------------------------------------------

/** Write an executable stand-in for the openclaw CLI; returns its path. */
function fakeOpenClaw(body: string): string {
  const dir = mkdtempSync(join(tmpdir(), "a2a-oc-fake-"));
  const path = join(dir, "openclaw");
  writeFileSync(path, `#!/usr/bin/env node\n${body}\n`);
  chmodSync(path, 0o755);
  return path;
}

test("runOpenClawTurn pipes the prompt to stdin and parses the reply", async () => {
  const bin = fakeOpenClaw(`
    let input = "";
    process.stdin.setEncoding("utf8");
    process.stdin.on("data", (c) => (input += c));
    process.stdin.on("end", () => {
      console.log(JSON.stringify({
        status: "ok",
        summary: "completed",
        result: { payloads: [{ text: "echo:" + input.trim() }], meta: { durationMs: 5 } },
      }));
    });
  `);
  const result = await runOpenClawTurn({ openclawAgent: "fake", message: "ping ", bin });
  assert.equal(result.text, "echo:ping");
});

test("runOpenClawTurn reports a non-zero exit as an exit failure", async () => {
  const bin = fakeOpenClaw(`console.error("boom from cli"); process.exit(3);`);
  await assert.rejects(
    runOpenClawTurn({ openclawAgent: "fake", message: "x", bin }),
    (err: unknown) => err instanceof OpenClawTurnError && err.kind === "exit" && err.exitCode === 3,
  );
});

test("runOpenClawTurn uses the CLI message when the exit is non-zero but an envelope exists", async () => {
  const bin = fakeOpenClaw(`
    console.log(JSON.stringify({ ok: false, error: { type: "cli_error", message: "agent not found" } }));
    process.exit(1);
  `);
  await assert.rejects(
    runOpenClawTurn({ openclawAgent: "fake", message: "x", bin }),
    (err: unknown) =>
      err instanceof OpenClawTurnError && err.kind === "status" && err.message.includes("agent not found"),
  );
});

test("a missing binary surfaces as a spawn failure, not an unhandled error", async () => {
  await assert.rejects(
    runOpenClawTurn({ openclawAgent: "fake", message: "x", bin: "/nonexistent/openclaw-binary" }),
    (err: unknown) => err instanceof OpenClawTurnError && err.kind === "spawn",
  );
});

test("the watchdog kills a wedged turn", async () => {
  const bin = fakeOpenClaw(`setTimeout(() => console.log("too late"), 10_000);`);
  await assert.rejects(
    runOpenClawTurn({ openclawAgent: "fake", message: "x", bin, timeoutSec: 0.1, killGraceMs: 100 }),
    (err: unknown) => err instanceof OpenClawTurnError && err.kind === "timeout",
  );
});

test("kill() cancels a running turn", async () => {
  const bin = fakeOpenClaw(`setTimeout(() => console.log("never"), 10_000);`);
  const turn = startOpenClawTurn({ openclawAgent: "fake", message: "x", bin });
  turn.kill();
  await assert.rejects(
    turn.result,
    (err: unknown) => err instanceof OpenClawTurnError && err.kind === "killed",
  );
});
