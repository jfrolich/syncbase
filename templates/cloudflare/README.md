# Syncbase Cloudflare Edge Deployment Template

End-to-end production template deploying Syncbase on Cloudflare Workers + SQLite Durable Objects + R2 with the precompiled engine (`@syncbase/wasm`).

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

## File uploads

To enable `store.files` with a 10 MiB upload limit, set `SYNCBASE_MAX_FILE_BYTES = "10485760"` under `[vars]` in `wrangler.toml`. Leave it unset to disable file access. Keep the existing `SYNCBASE_R2` bucket private.

The Worker checks the user's JWT for uploads, downloads, deletion and link creation. A reader can call `await store.files.signedUrl(id)` to share a read-only URL for five minutes. Anyone with that URL can fetch the file without a JWT until the link expires or the uploader deletes the file. The Worker signs links with `JWT_SECRET`; no S3 credentials are required.
