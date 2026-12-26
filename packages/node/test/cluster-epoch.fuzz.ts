/** The cluster tests again, with those the critical path runs in one WAL mode in both. */
process.env.SYNCBASE_BOTH_WAL_MODES = "1";
await import("./cluster-epoch.test.ts");
await import("./cluster-s3.test.ts");

export {};
