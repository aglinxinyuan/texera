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

import { computeLoopBadges, parseLoopTraceLine } from "./loop-trace.util";

describe("loop-trace.util", () => {
  it("parses start, end, and conflict messages", () => {
    expect(parseLoopTraceLine('[WAFFLE_TRACE] start {"K": 3}')).toEqual({
      kind: "start",
      vars: { K: 3 },
    });
    expect(parseLoopTraceLine('[WAFFLE_TRACE] end {"repeat": false, "vars": {"K": 6, "psnr": 26.35}}')).toEqual({
      kind: "end",
      vars: { K: 6, psnr: 26.35 },
      repeat: false,
    });
    expect(
      parseLoopTraceLine(
        "RuntimeError: process_state changed loop variable K from 2 to 3: a loop's variables must not change"
      )
    ).toEqual({
      kind: "conflict",
      variable: "K",
      fromVal: "2",
      toVal: "3",
    });
  });

  it("propagates enclosing loop variables to body operators and preserves conflict badges", () => {
    const ops = [
      { operatorID: "s", operatorType: "LoopStart" },
      { operatorID: "km", operatorType: "PythonUDFV2" },
      { operatorID: "e", operatorType: "LoopEnd" },
    ];
    const links = [
      { source: { operatorID: "s" }, target: { operatorID: "km" } },
      { source: { operatorID: "km" }, target: { operatorID: "e" } },
    ];
    const badges = computeLoopBadges(ops, links, [
      { operatorId: "s", message: '[WAFFLE_TRACE] start {"K": 2}' },
      { operatorId: "s", message: '[WAFFLE_TRACE] start {"K": 3}' },
      { operatorId: "e", message: '[WAFFLE_TRACE] end {"repeat": true, "vars": {"K": 4, "psnr": 23.59}}' },
    ]);
    expect(badges.get("s")).toEqual({ label: "Iter 2 | K=3", tone: "active" });
    expect(badges.get("km")).toEqual({ label: "K=3", tone: "active" });
    expect(badges.get("e")).toEqual({ label: "K=4, psnr=23.59 -> repeat", tone: "active" });

    const conflictBadges = computeLoopBadges(ops, links, [
      { operatorId: "s", message: '[WAFFLE_TRACE] start {"K": 2}' },
      { operatorId: "km", message: "process_state changed loop variable K from 2 to 3" },
    ]);
    expect(conflictBadges.get("km")).toEqual({ label: "Conflict: K 2->3", tone: "error" });
  });
});
