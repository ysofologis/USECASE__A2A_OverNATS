/**
 * a2a-openclaw-adapter — bridge between an OpenClaw agent and the A2A-over-NATS
 * mesh: `serveOpenClawAgent()` exposes an OpenClaw agent as an A2A agent, and
 * `runOpenClawTurn()` runs one headless turn for scripts and tests.
 */
export {
  serveOpenClawAgent,
  promptOf,
  sessionKeyFor,
  type OpenClawAgentOptions,
} from "./agent.js";
export {
  runOpenClawTurn,
  startOpenClawTurn,
  buildTurnArgs,
  parseTurnEnvelope,
  extractJsonObject,
  OpenClawTurnError,
  DEFAULT_OPENCLAW_BIN,
  KILL_GRACE_MS,
  type OpenClawTurnOptions,
  type OpenClawTurnResult,
  type OpenClawTurnHandle,
  type OpenClawThinking,
  type OpenClawPayload,
  type OpenClawTurnFailureKind,
} from "./openclaw.js";
export { serveAgent, connectA2A, textOf } from "a2a-nats-client";
export type { ServedAgent, AgentSkillDef, TaskContext } from "a2a-nats-client";
