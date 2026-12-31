import { z } from "zod";
import type { SchemaChange } from "../shared/types.ts";

export class ApiFailure extends Error {
  constructor(readonly status: number, message: string, readonly diff?: SchemaChange[]) { super(message); }
}
export function check(value: unknown, status = 400, reason = "Invalid request"): asserts value {
  if (!value) throw new ApiFailure(status, reason);
}
export function requireAuth(value: unknown): asserts value { check(value, 401, "Invalid or expired credentials"); }
export function permit(value: unknown): asserts value { check(value, 403, "Permission denied"); }
export function found<T>(value: T | undefined | null): T {
  check(value != null, 404, "Not found");
  return value;
}
export const ok = () => Response.json({ ok: true });
export async function respond(run: () => Promise<Response>): Promise<Response> {
  try { return await run(); }
  catch (error) {
    if (error instanceof ApiFailure) return Response.json({ error: error.message, diff: error.diff }, { status: error.status });
    if (error instanceof z.ZodError || error instanceof SyntaxError || error instanceof URIError) return Response.json({ error: "Invalid request" }, { status: 400 });
    console.error({ category: "sync", message: "Sync Engine request failed", cause: String(error) });
    return Response.json({ error: "Sync Engine unavailable" }, { status: 503 });
  }
}
export const id = () => crypto.randomUUID().replaceAll("-", "");
export const secret = () => id() + id();
export const scope = z.enum(["projects:read", "projects:write", "data:read", "data:write", "tokens:mint"]);
export const credentials = z.object({ email: z.string().trim().pipe(z.email()).transform(s => s.toLowerCase()), password: z.string().min(8).max(1024) });
