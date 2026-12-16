/*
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

package org.apache.texera.amber.operator.loop

import com.fasterxml.jackson.annotation.JsonProperty
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaTitle
import org.apache.texera.amber.pybuilder.PyStringTypes.EncodableString
import org.apache.texera.amber.pybuilder.PythonTemplateBuilder.PythonTemplateBuilderStringContext

class LoopStartOpDesc extends LoopOpDesc {
  @JsonProperty(required = true, defaultValue = "i = 0")
  @JsonSchemaTitle("init()")
  var initialization: EncodableString = ""

  @JsonProperty(required = true, defaultValue = "D.iloc[i]")
  @JsonSchemaTitle("provideData()")
  var output: EncodableString = ""

  override protected def operatorName: String = "LoopStart"

  override protected def operatorDescription: String =
    "Begin a visual loop block (fixed or adaptive parameter sweep) paired with LoopEnd. init() initializes persistent loop variables (read inside body Python UDFs via self.control_variable['name']) and provideData() selects each trial's input table from D (use D to replay all rows each trial)."

  // Jump target. The scheduler ships the input port's base URI to workers
  // so they can locate the loop input and its separate checkpoint.
  override protected def isLoopStart: Boolean = true

  // The scheduler resolves this loop's bookkeeping URIs from this port's
  // single reader (WorkflowExecutionManager requires exactly one storage
  // pair), so fan-in here has no meaning -- put a Union before the loop.
  override protected def disallowMultiInputLinks: Boolean = true

  // `initialization` and `output` are base64-wrapped by `pyb`; see
  // LoopOpDesc.generatePythonCode.
  override def generatePythonCode(): String = {
    pyb"""
       |from pytexera import *
       |class ProcessLoopStartOperator(LoopStartOperator):
       |    @overrides
       |    def open(self):
       |        self.run_initialization($initialization)
       |
       |    @overrides
       |    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
       |        yield self.eval_output($output, table)
       |""".encode
  }
}
