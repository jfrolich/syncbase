# Syncbase Cloudflare Edge Deployment Template

End-to-end production template deploying Syncbase on Cloudflare Workers + SQLite Durable Objects + R2 with precompiled Rust `syncbase-wasm`.

## Setup

1. Create the R2 bucket:
   ```bash
   wrangler r2 bucket create syncbase-segments
   ```
2. Set the HS256 JWT signing secret:
   ```bash
   wrangler secret put JWT_SECRET
   ```
3. Mint a test client token via the Syncbase CLI:
   ```bash
   bun run packages/cli/src/index.ts token \
     --secret "$JWT_SECRET" \
     --user alice \
     --workspace default \
     --groups team:eng
   ```
4. Run locally or deploy globally:
   ```bash
   bun run dev
   bun run deploy
   ```
