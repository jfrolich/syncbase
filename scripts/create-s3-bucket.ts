/**
 * Create an S3 bucket with one SigV4-signed `PUT /<bucket>`, so CI needs no
 * `aws` CLI or `mc`. An existing bucket is fine.
 *
 *   bun run scripts/create-s3-bucket.ts
 *
 * Reads the variables of `packages/node/test/live-s3.test.ts`:
 * SYNCBASE_LIVE_S3_ENDPOINT (required), SYNCBASE_LIVE_S3_BUCKET (syncbase-ci),
 * SYNCBASE_LIVE_S3_ACCESS_KEY / SYNCBASE_LIVE_S3_SECRET_KEY (rustfsadmin),
 * SYNCBASE_LIVE_S3_REGION (us-east-1). Waits up to 60 s for the endpoint to answer.
 */

import { signAwsV4Request } from "../packages/node/src/s3-r2.ts";

const endpoint = process.env.SYNCBASE_LIVE_S3_ENDPOINT?.replace(/\/+$/, "");
if (!endpoint) {
  console.error("create-s3-bucket: set SYNCBASE_LIVE_S3_ENDPOINT");
  process.exit(1);
}
const bucket = process.env.SYNCBASE_LIVE_S3_BUCKET || "syncbase-ci";
const region = process.env.SYNCBASE_LIVE_S3_REGION || "us-east-1";
const accessKeyId = process.env.SYNCBASE_LIVE_S3_ACCESS_KEY || "rustfsadmin";
const secretAccessKey = process.env.SYNCBASE_LIVE_S3_SECRET_KEY || "rustfsadmin";

const deadline = Date.now() + 60_000;
for (;;) {
  let failure: string;
  try {
    const signed = await signAwsV4Request({ method: "PUT", url: `${endpoint}/${bucket}`, region, accessKeyId, secretAccessKey });
    const res = await fetch(signed.url, { method: "PUT", headers: signed.headers });
    const body = await res.text();
    if (res.ok) {
      console.log(`create-s3-bucket: created ${bucket} on ${endpoint}`);
      break;
    }
    if (res.status === 409 && /BucketAlreadyOwnedByYou|BucketAlreadyExists/.test(body)) {
      console.log(`create-s3-bucket: ${bucket} already exists on ${endpoint}`);
      break;
    }
    failure = `${res.status} ${body.slice(0, 300)}`;
    // A wrong key or a bad request will not get better; a server that is still starting will.
    if (res.status < 500) {
      console.error(`create-s3-bucket: PUT /${bucket} failed: ${failure}`);
      process.exit(1);
    }
  } catch (err) {
    failure = err instanceof Error ? err.message : String(err);
  }
  if (Date.now() > deadline) {
    console.error(`create-s3-bucket: ${endpoint} did not accept PUT /${bucket} within 60 s: ${failure}`);
    process.exit(1);
  }
  await Bun.sleep(500);
}
