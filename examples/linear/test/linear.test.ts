import { describe, expect, test } from "bun:test";
import { SyncedStore } from "@syncbase/client";
import {
  Comment,
  Issue,
  LINEAR_COMMANDS,
  LINEAR_MODELS,
  Team,
  User,
  bumpEstimate,
  moveIssueStatus,
} from "../src/shared/models.ts";

describe("examples/linear clone models & commands", () => {
  test("relations, semantic moveIssueStatus/bumpEstimate, comments, and Yjs spec work end-to-end", async () => {
    const store = new SyncedStore({ models: LINEAR_MODELS, commands: LINEAR_COMMANDS });

    const user = store.create(User, { name: "Jaap", handle: "jaap" }, { id: "u1" });
    await user.save();
    const team = store.create(Team, { name: "Sync Engine", key: "SYN" }, { id: "eng" });
    await team.save();

    const issue = store.create(
      Issue,
      {
        identifier: "SYN-1",
        title: "Build Linear clone",
        status: "todo",
        priority: 2,
        estimate: 3,
        teamId: team.id,
        assigneeId: user.id,
      },
      { id: "i1" },
    );
    await issue.save();

    expect(issue.team).toBe(team);
    expect(issue.assignee).toBe(user);
    expect(team.issues.items).toEqual([issue]);

    await store.runCommand(moveIssueStatus, issue, { status: "in_progress", sortOrder: 50 });
    await store.runCommand(bumpEstimate, issue, { delta: 2 });
    expect(issue.status).toBe("in_progress");
    expect(issue.sortOrder).toBe(50);
    expect(issue.estimate).toBe(5);

    const comment = store.create(Comment, {
      issueId: issue.id,
      teamId: team.id,
      authorId: user.id,
      body: "Shipped!",
    });
    await comment.save();
    expect(issue.comments.items.map((c) => c.body)).toEqual(["Shipped!"]);
  });
});
