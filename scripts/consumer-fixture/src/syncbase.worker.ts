import { serveSyncbaseHost } from "@syncbase/client";
import { MODELS } from "./models";

serveSyncbaseHost({ models: MODELS });
