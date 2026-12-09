// On your own server, after you have checked who is signing in.
import { signSyncbaseToken } from "@syncbase/cf";

const token = await signSyncbaseToken(
  {
    sub: "agent:builder",    // who this is
    workspaceId: "acme",     // which workspace
    syncGroups: ["proj:42"], // what it may read and write
  },
  env.JWT_SECRET,
  { expiresInSeconds: 3600 },
);
