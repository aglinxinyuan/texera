/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { OperatorLink, OperatorPredicate } from "../types/workflow-common.interface";
import { enclosingLoopStarts } from "./loop-block.util";

export type LoopBadgeTone = "active" | "done" | "error";

export interface OperatorLoopBadge {
  label: string;
  tone: LoopBadgeTone;
}

export type ParsedLoopTrace =
  | { kind: "start"; vars: Record<string, unknown> }
  | { kind: "end"; vars: Record<string, unknown>; repeat: boolean }
  | { kind: "conflict"; variable: string; fromVal: string; toVal: string };

const START_PREFIX = "[WAFFLE_TRACE] start ";
const END_PREFIX = "[WAFFLE_TRACE] end ";
const CONFLICT_RE = /process_state changed loop variable (\S+) from ([^\s:;,]+) to ([^\s:;,]+)/;

export function parseLoopTraceLine(text: string): ParsedLoopTrace | undefined {
  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (line.startsWith(START_PREFIX)) {
      try {
        const parsed = JSON.parse(line.slice(START_PREFIX.length));
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          return { kind: "start", vars: parsed as Record<string, unknown> };
        }
      } catch {
        // Ignore malformed trace line
      }
    } else if (line.startsWith(END_PREFIX)) {
      try {
        const parsed = JSON.parse(line.slice(END_PREFIX.length)) as {
          vars?: Record<string, unknown>;
          repeat?: boolean;
        };
        if (parsed && typeof parsed === "object" && typeof parsed.repeat === "boolean") {
          return { kind: "end", vars: parsed.vars ?? {}, repeat: parsed.repeat };
        }
      } catch {
        // Ignore malformed trace line
      }
    } else {
      const m = CONFLICT_RE.exec(line);
      if (m) {
        return { kind: "conflict", variable: m[1], fromVal: m[2], toVal: m[3] };
      }
    }
  }
  return undefined;
}

export function formatLoopVars(vars: Record<string, unknown>, maxItems = 2): string {
  return Object.entries(vars)
    .slice(0, maxItems)
    .map(([k, v]) => `${k}=${String(v)}`)
    .join(", ");
}

export function computeLoopBadges(
  operators: ReadonlyArray<Pick<OperatorPredicate, "operatorID" | "operatorType">>,
  links: ReadonlyArray<{
    source: Pick<OperatorLink["source"], "operatorID">;
    target: Pick<OperatorLink["target"], "operatorID">;
  }>,
  consoleEvents: ReadonlyArray<{ operatorId: string; message: string }>
): ReadonlyMap<string, OperatorLoopBadge> {
  const startIterations = new Map<string, number>();
  const startVars = new Map<string, Record<string, unknown>>();
  const badges = new Map<string, OperatorLoopBadge>();

  for (const evt of consoleEvents) {
    const parsed = parseLoopTraceLine(evt.message);
    if (!parsed) {
      continue;
    }
    if (parsed.kind === "start") {
      const iter = (startIterations.get(evt.operatorId) ?? 0) + 1;
      startIterations.set(evt.operatorId, iter);
      startVars.set(evt.operatorId, parsed.vars);
      const summary = formatLoopVars(parsed.vars);
      badges.set(evt.operatorId, {
        label: summary ? `Iter ${iter} | ${summary}` : `Iter ${iter}`,
        tone: "active",
      });
    } else if (parsed.kind === "end") {
      const summary = formatLoopVars(parsed.vars);
      badges.set(evt.operatorId, {
        label: parsed.repeat ? `${summary} -> repeat` : `Stop | ${summary}`,
        tone: parsed.repeat ? "active" : "done",
      });
    } else if (parsed.kind === "conflict") {
      badges.set(evt.operatorId, {
        label: `Conflict: ${parsed.variable} ${parsed.fromVal}->${parsed.toVal}`,
        tone: "error",
      });
    }
  }

  // Propagate active enclosing loop variables onto body operators that do not already have a badge.
  const enclosing = enclosingLoopStarts(operators, links);
  for (const op of operators) {
    if (badges.has(op.operatorID)) {
      continue;
    }
    const around = enclosing.get(op.operatorID);
    if (!around || around.length === 0) {
      continue;
    }
    const merged: Record<string, unknown> = {};
    for (const startId of around) {
      const vars = startVars.get(startId);
      if (vars) {
        Object.assign(merged, vars);
      }
    }
    const summary = formatLoopVars(merged, 3);
    if (summary) {
      badges.set(op.operatorID, { label: summary, tone: "active" });
    }
  }

  return badges;
}
