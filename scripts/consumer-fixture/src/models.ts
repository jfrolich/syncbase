import { Model, field, model } from "@syncbase/client";

@model({ name: "Team" })
export class Team extends Model {
  @field() accessor name = "";
}

export const MODELS = [Team];
