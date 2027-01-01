declare module "*.md" {
  const text: string;
  export default text;
}

// Use the runtime's structural interfaces alongside the repository's DOM/Bun globals.
declare module "cloudflare:workers" {
  export class DurableObject {
    protected ctx: import("./platform.ts").State;
    protected env: import("./platform.ts").Env;
    constructor(ctx: import("./platform.ts").State, env: import("./platform.ts").Env);
  }
  export class WorkerEntrypoint<Props> {
    /** Public only in the types, so that a caller can name the props. */
    ctx: import("./platform.ts").Context & { props: Props };
    protected env: import("./platform.ts").Env;
    constructor(ctx: import("./platform.ts").Context & { props: Props }, env: import("./platform.ts").Env);
  }
}
