/** One line of the extracted Jira dataset (`extract.ts`). Times are ms since the epoch (0: unknown). */
export interface JiraIssue {
  /** Jira instance: `Apache`, `RedHat`, `Mojang`, … */
  repo: string;
  /** `HADOOP-1234` */
  key: string;
  projectKey: string;
  projectName: string;
  summary: string;
  description: string;
  status: string;
  /** Jira status category: `new`, `indeterminate` or `done`. */
  statusCategory: string;
  resolution: string | null;
  priority: string | null;
  type: string;
  labels: string[];
  components: string[];
  /** Anonymised user ids (UUIDs). */
  assignee: string | null;
  reporter: string | null;
  created: number;
  updated: number;
  fixVersions: string[];
  sprints: JiraSprint[];
  storyPoints: number | null;
  epic: string | null;
  comments: Array<{ author: string | null; created: number; body: string }>;
}

export interface JiraSprint {
  id: string;
  name: string;
  state: string;
  startDate: number;
}
