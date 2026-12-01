import { useModel, useCollection, useAwareness } from "@syncbase/react";

export function RunView({ run: initialRun }: { run: Run }) {
  const run = useModel(initialRun);                // tracks fields read in JSX, no observer()
  const steps = useCollection(run.steps);          // suspends until hydrated
  const { peers } = useAwareness(`run:${run.id}`); // who is here, human or agent

  return (
    <section>
      <header>{run.status} · {run.tokensUsed} tokens · {peers.length} watching</header>
      {steps.map((s) => <StepRow key={s.id} step={s} />)}
      <button onClick={() => { run.status = "done"; void run.save(); }}>
        Mark done {/* renders in 0 ms, syncs in one hop */}
      </button>
    </section>
  );
}
