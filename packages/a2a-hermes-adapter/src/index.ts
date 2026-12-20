/**
 * a2a-hermes-adapter — bridge between a Hermes Agent and the A2A-over-NATS
 * mesh: `serveHermesAgent()` exposes a Hermes agent as an A2A agent, and
 * `runHermesTurn()` runs one headless turn for scripts and tests.
 */
export {
  serveHermesAgent,
  promptOf,
  type HermesAgentOptions,
} from "./agent.js";
export {
  runHermesTurn,
  startHermesTurn,
  buildTurnArgs,
  parseTurnEnvelope,
  HermesTurnError,
  DEFAULT_HERMES_BIN,
  KILL_GRACE_MS,
  type HermesTurnOptions,
  type HermesTurnResult,
  type HermesTurnHandle,
  type HermesTurnFailureKind,
} from "./hermes.js";
export { serveAgent, connectA2A, textOf } from "a2a-nats-client";
export type { ServedAgent, AgentSkillDef, TaskContext } from "a2a-nats-client";
