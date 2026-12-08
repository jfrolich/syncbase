/**
 * The engine host (RFC 0004): the Rust engine, the OPFS replica and the one connection to
 * the server, shared by every tab. Commands run here, so it imports them with the models.
 */
import { serveSyncbaseHost } from "@syncbase/client";
import lockfile from "../../syncbase.lock.json";
import { ORCHESTRATOR_COMMANDS, ORCHESTRATOR_MODELS } from "../shared/models.ts";

// The schema is the lockfile's (`bun run lock`), the same one the tabs and the server use.
serveSyncbaseHost({ models: ORCHESTRATOR_MODELS, lockfile, commands: ORCHESTRATOR_COMMANDS });
