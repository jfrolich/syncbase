/**
 * The engine host (RFC 0004): the Rust engine, the OPFS replica and the one connection to
 * the server, shared by every tab. Commands run here, so it imports them with the models.
 */
import { serveSyncbaseHost } from "@syncbase/client";
import { ORCHESTRATOR_COMMANDS, ORCHESTRATOR_MODELS } from "../shared/models.ts";

serveSyncbaseHost({ models: ORCHESTRATOR_MODELS, commands: ORCHESTRATOR_COMMANDS });
