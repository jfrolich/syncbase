# syncbase serve: one replica of a Syncbase cluster (or a standalone server).
#
#   docker build -t syncbase .
#   docker run -p 8080:8080 -v ./templates/docker/models.ts:/app/schema/models.ts:ro \
#     -e SYNCBASE_JWT_SECRET=change-me syncbase --schema /app/schema/models.ts
#
# Everything after the image name is passed to `syncbase serve`; `--help` lists
# every flag and its environment variable. docker-compose.yml runs three
# replicas against RustFS.
#
# Bun runs the TypeScript sources directly, so nothing is compiled. The Bun
# version matches CI.

# Installed on the build machine's own architecture, targeting TARGETARCH's
# optional native binaries (such as `@tsrs/linux-*-gnu`) without emulation.
FROM --platform=$BUILDPLATFORM oven/bun:1.4.0-slim AS deps

ARG TARGETARCH
WORKDIR /app

# The server packages only. bun.lock also lists the examples and the browser
# packages; Bun skips workspaces that are not on disk.
COPY package.json bun.lock tsconfig.json tsconfig.base.json ./
COPY packages/reactive packages/reactive
COPY packages/client packages/client
COPY packages/wasm packages/wasm
COPY packages/runtime packages/runtime
COPY packages/cf packages/cf
COPY packages/schema packages/schema
COPY packages/node packages/node
COPY packages/cli packages/cli

# --production leaves out the root devDependencies and keeps `tsrs`, which
# @syncbase/schema needs to read a schema file.
RUN case "${TARGETARCH:-amd64}" in \
      amd64) CPU=x64 ;; \
      arm64) CPU=arm64 ;; \
      *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
 && bun install --frozen-lockfile --production --os=linux --libc=glibc --cpu="$CPU"

FROM oven/bun:1.4.0-slim

WORKDIR /app
COPY --from=deps /app /app

RUN mkdir -p /var/lib/syncbase /app/schema \
  && chown bun:bun /var/lib/syncbase

ENV NODE_ENV=production \
    SYNCBASE_DATA_DIR=/var/lib/syncbase \
    PORT=8080 \
    HOST=0.0.0.0

USER bun
VOLUME /var/lib/syncbase
EXPOSE 8080

# SIGTERM drains: the replica consolidates, hands its workspaces back and exits 0.
STOPSIGNAL SIGTERM

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD bun -e 'fetch("http://127.0.0.1:" + (process.env.PORT || 8080) + "/health").then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))'

ENTRYPOINT ["bun", "packages/cli/src/index.ts", "serve"]
