import syncbase from "@syncbase/vite";
import { defineConfig } from "vite";

export default defineConfig({ plugins: [syncbase()] });
