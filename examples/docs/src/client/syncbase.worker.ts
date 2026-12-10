/**
 * The engine host: the Rust engine, the local replica and the one connection to the server,
 * shared by every tab of the app. Commands run here, so the host imports them with the models.
 */
import { serveSyncbaseHost } from "@syncbase/client";
import lockfile from "../../syncbase.lock.json";
import { DOCS_COMMANDS, DOCS_MODELS } from "../shared/models.ts";

serveSyncbaseHost({ models: DOCS_MODELS, lockfile, commands: DOCS_COMMANDS });
