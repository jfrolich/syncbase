import "@syncbase/ui/global.css";
import * as stylex from "@stylexjs/stylex";
import { BootScreen, ToastProvider, TooltipProvider, useToast } from "@syncbase/ui";
import { cloudTheme, cloudShadowTheme } from "@syncbase/ui/cloud-theme.stylex";
import { lazy, Suspense } from "react";
import { createRoot } from "react-dom/client";
import { api, CloudApiError } from "./api.ts";
import { message, Status, useResource } from "./lib/common.tsx";
import { AuthPage } from "./pages/AuthPage.tsx";

const App = lazy(() => import("./App.tsx"));
const opening = <BootScreen label="Opening Syncbase Cloud" />;
function Session() {
  const { data, setData, error, reload } = useResource(async () => {
    try {
      return (await api.me()).account;
    } catch (e) {
      if (e instanceof CloudApiError && e.status === 401) return null;
      throw e;
    }
  }, []);
  const toast = useToast();
  if (error) return <Status error={error} reload={reload} />;
  if (data === undefined) return opening;
  if (!data) return <AuthPage onSuccess={setData} />;
  return (
    <Suspense fallback={opening}>
      <App
        account={data}
        signOut={async () => {
          try {
            await api.logout();
          } catch (e) {
            if (!(e instanceof CloudApiError && e.status === 401)) {
              toast({ title: message(e), tone: "danger" });
              return;
            }
          }
          history.replaceState(null, "", "/");
          setData(null);
        }}
      />
    </Suspense>
  );
}

document.body.className = stylex.props(cloudTheme, cloudShadowTheme).className!;
createRoot(document.getElementById("root")!).render(
  <TooltipProvider>
    <ToastProvider>
      <Session />
    </ToastProvider>
  </TooltipProvider>,
);
