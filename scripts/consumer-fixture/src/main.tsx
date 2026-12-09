import { createBrowserSyncbase } from "@syncbase/client";
import { SyncbaseProvider, useModel } from "@syncbase/react";
import { createRoot } from "react-dom/client";
import { MODELS, Team } from "./models";

const { store } = createBrowserSyncbase({
  models: MODELS,
  worker: (kind, name) =>
    kind === "shared"
      ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
      : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
  baseUrl: "http://localhost:8787",
  userId: "alice",
  syncGroups: [],
});
const team = store.create(Team, { name: "Engineering" });

function Name() {
  const name: string = useModel(team).name;
  return <b>{name}</b>;
}

// @ts-expect-error a field keeps its type through the published declarations
export const wrong: number = team.name;

createRoot(document.getElementById("root")!).render(
  <SyncbaseProvider store={store}>
    <Name />
  </SyncbaseProvider>,
);
