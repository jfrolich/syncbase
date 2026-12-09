function IssueTitle({ issue }: { issue: Issue }) {
  return (
    <input
      value={issue.title}
      onChange={(e) => {
        issue.title = e.target.value; // 1. the local copy changes, the screen repaints
        void issue.save();            // 2. queued for the server; nothing to wait for
      }}
    />
  );
}
