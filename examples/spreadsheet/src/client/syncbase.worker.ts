/**
 * The engine host (RFC 0004): the Rust engine, the OPFS replica and the one connection to the
 * server, shared by every tab. Commands run here (also inside what-if overlays), so it imports
 * them with the models. The schema is the lockfile's (`bun run lock`).
 */
import { serveSyncbaseHost } from "@syncbase/client";
import lockfile from "../../syncbase.lock.json";
import { SPREADSHEET_COMMANDS, SPREADSHEET_MODELS } from "../shared/models.ts";

serveSyncbaseHost({ models: SPREADSHEET_MODELS, lockfile, commands: SPREADSHEET_COMMANDS });
