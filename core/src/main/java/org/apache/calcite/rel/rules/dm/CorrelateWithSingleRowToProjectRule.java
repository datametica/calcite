/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.calcite.rel.rules.dm;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.logical.LogicalCorrelate;
import org.apache.calcite.rel.rules.TransformationRule;

import org.immutables.value.Value;

/**
 * CorrelateWithSingleRowToProjectRule removes INNER/LEFT LogicalCorrelate
 * with a single-row LogicalValues on the right-hand side.
 */
@Value.Enclosing
public class CorrelateWithSingleRowToProjectRule
    extends RelRule<CorrelateWithSingleRowToProjectRule.Config>
    implements TransformationRule {

  private RuleMatchExtension extension;

  /**
   * Creates the rule.
   */
  protected CorrelateWithSingleRowToProjectRule(Config config) {
    super(config);
  }

  public void setExtension(RuleMatchExtension extension) {
    this.extension = extension;
  }

  @Override public void onMatch(RelOptRuleCall call) {
    extension.execute(call);
  }

  /**
   * Rule configuration using Immutables-style.
   */
  @Value.Immutable
  public interface Config extends RelRule.Config {
    CorrelateWithSingleRowToProjectRule.Config DEFAULT =
        ImmutableCorrelateWithSingleRowToProjectRule.Config.of()
            .withOperandSupplier(b ->
                b.operand(LogicalCorrelate.class)
                    .inputs(
                        b1 -> b1.operand(RelNode.class).anyInputs(),
                        b2 -> b2.operand(Project.class)
                            .predicate(it ->
                                it.estimateRowCount(it.getCluster().getMetadataQuery()) == 1.0D)
                            .anyInputs())
            )
            .withDescription("RemoveSingleRowCorrelateRule")
            .as(CorrelateWithSingleRowToProjectRule.Config.class);

    @Override default CorrelateWithSingleRowToProjectRule toRule() {
      return new CorrelateWithSingleRowToProjectRule(this);
    }
  }
}
