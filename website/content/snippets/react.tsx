import { observer, useCollection, useAwareness } from "@syncbase/react";

export const RunView = observer(({ run }: { run: Run }) => {
  const steps = useCollection(run.steps);          // suspends until hydrated
  const { peers } = useAwareness(`run:${run.id}`); // who is here, human or agent

  return (
    <section>
      <header>{run.status} · {run.tokensUsed} tokens · {peers.length} watching</header>
      {steps.map((s) => <StepRow key={s.id} step={s} />)}
      <button onClick={() => { run.status = "done"; run.save(); }}>
        Mark done {/* renders in 0 ms, syncs in one hop */}
      </button>
    </section>
  );
});
