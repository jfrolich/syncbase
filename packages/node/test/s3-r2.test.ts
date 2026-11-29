import { describe, expect, test } from "bun:test";
import { S3ObjectStore, signAwsV4Request } from "../src/s3-r2.ts";

describe("S3ObjectStore & AWS SigV4 signing for @syncbase/node", () => {
  test("signAwsV4Request produces valid AWS4-HMAC-SHA256 authorization and canonical headers", async () => {
    const signed = await signAwsV4Request({
      method: "GET",
      url: "https://acct.r2.cloudflarestorage.com/syncbase-segments/workspaces/ws1/manifest.json",
      region: "auto",
      accessKeyId: "AKIAIOSFODNN7EXAMPLE",
      secretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
      headers: { range: "bytes=0-31" },
      now: new Date("2026-11-29T12:00:00.000Z"),
    });

    expect(signed.headers["x-amz-date"]).toBe("20261129T120000Z");
    expect(signed.headers["x-amz-content-sha256"]).toBe(
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    );
    expect(signed.headers["authorization"]).toMatch(
      /^AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE\/20261129\/auto\/s3\/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=[0-9a-f]{64}$/,
    );
  });

  test("S3ObjectStore supports PUT, GET, HTTP Range offset/suffix, LIST, and DELETE against an S3 HTTP endpoint", async () => {
    const objects = new Map<string, Uint8Array>();
    let lastAuthHeader = "";
    let lastRangeHeader = "";

    const server = Bun.serve({
      port: 0,
      async fetch(req) {
        const url = new URL(req.url);
        lastAuthHeader = req.headers.get("authorization") ?? "";
        lastRangeHeader = req.headers.get("range") ?? "";

        // Path style: /<bucket>/<key>
        const parts = url.pathname.replace(/^\/+/, "").split("/");
        const key = parts.slice(1).join("/");

        if (req.method === "GET" && url.searchParams.get("list-type") === "2") {
          const prefix = url.searchParams.get("prefix") ?? "";
          const keys = Array.from(objects.keys())
            .filter((k) => k.startsWith(prefix))
            .map((k) => `<Contents><Key>${k}</Key></Contents>`)
            .join("");
          return new Response(`<ListBucketResult>${keys}</ListBucketResult>`, {
            headers: { "content-type": "application/xml" },
          });
        }

        if (req.method === "PUT") {
          objects.set(key, new Uint8Array(await req.arrayBuffer()));
          return new Response(null, { status: 200 });
        }

        if (req.method === "DELETE") {
          objects.delete(key);
          return new Response(null, { status: 204 });
        }

        if (req.method === "GET") {
          const data = objects.get(key);
          if (!data) return new Response("NoSuchKey", { status: 404 });
          if (lastRangeHeader) {
            const mSuffix = /^bytes=-(\d+)$/.exec(lastRangeHeader);
            if (mSuffix) {
              const suffix = Number(mSuffix[1]);
              return new Response(data.slice(Math.max(0, data.length - suffix)), { status: 206 });
            }
            const mRange = /^bytes=(\d+)-(\d*)$/.exec(lastRangeHeader);
            if (mRange) {
              const start = Number(mRange[1]);
              const end = mRange[2] ? Number(mRange[2]) + 1 : data.length;
              return new Response(data.slice(start, end), { status: 206 });
            }
          }
          return new Response(new Uint8Array(data), { status: 200 });
        }

        return new Response("Method Not Allowed", { status: 405 });
      },
    });

    try {
      const store = new S3ObjectStore({
        endpoint: `http://127.0.0.1:${server.port}`,
        bucket: "syncbase-test",
        region: "auto",
        accessKeyId: "test-key",
        secretAccessKey: "test-secret",
        keyPrefix: "env/prod",
      });

      const payload = new Uint8Array(64);
      for (let i = 0; i < 64; i++) payload[i] = i;

      await store.put("workspaces/w1/seg-1.sbseg", payload);
      expect(lastAuthHeader).toContain("AWS4-HMAC-SHA256");

      // Full GET
      const full = await store.get("workspaces/w1/seg-1.sbseg");
      expect(full).not.toBeNull();
      expect(new Uint8Array(await full!.arrayBuffer())).toEqual(payload);

      // Suffix Range GET (e.g. 32-byte SBSEG001 trailer!)
      const trailer = await store.get("workspaces/w1/seg-1.sbseg", { range: { suffix: 16 } });
      expect(lastRangeHeader).toBe("bytes=-16");
      expect(new Uint8Array(await trailer!.arrayBuffer())).toEqual(payload.slice(48));

      // Offset+Length Range GET (e.g. posting block!)
      const slice = await store.get("workspaces/w1/seg-1.sbseg", {
        range: { offset: 10, length: 8 },
      });
      expect(lastRangeHeader).toBe("bytes=10-17");
      expect(new Uint8Array(await slice!.arrayBuffer())).toEqual(payload.slice(10, 18));
      expect(store.rangeReadCount).toBe(2);

      // List
      const listed = await store.list("workspaces/w1/");
      expect(listed).toEqual(["workspaces/w1/seg-1.sbseg"]);

      // Delete & 404
      await store.delete("workspaces/w1/seg-1.sbseg");
      expect(await store.get("workspaces/w1/seg-1.sbseg")).toBeNull();
    } finally {
      server.stop(true);
    }
  });
});
