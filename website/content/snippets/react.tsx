import { useAwareness } from "@syncbase/react";

export function RunView({ run }: { run: Run }) {
  const { peers } = useAwareness(`run:${run.id}`); // who is here, human or agent

  return (
    <section>
      <header>{run.status} · {run.tokensUsed} tokens · {peers.length} watching</header>
      {run.steps.map((s) => <StepRow key={s.id} step={s} />)}
      <button onClick={() => { run.status = "done"; void run.save(); }}>
        Mark done {/* renders in 0 ms, syncs in one hop */}
      </button>
    </section>
  );
}
