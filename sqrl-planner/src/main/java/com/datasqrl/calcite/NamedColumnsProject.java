/*
 * Copyright © 2021 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.calcite;

import java.util.List;
import java.util.Set;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexNode;

/**
 * A projection that the SQL of a database query writes with its column names, also when it selects
 * all columns of its input in their order. Calcite writes such a projection as {@code SELECT *},
 * which takes the columns by their position.
 *
 * <p>Use it on the scan of a table that the pipeline does not create. The row type of such a scan
 * has the columns that the script declares, but the stored table can have them in another order, or
 * have more of them.
 */
public class NamedColumnsProject extends Project {

  private NamedColumnsProject(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode input,
      List<? extends RexNode> projects,
      RelDataType rowType) {
    super(cluster, traitSet, List.of(), input, projects, rowType, Set.of());
  }

  /** Selects the columns of the input's row type by their names. */
  public static NamedColumnsProject of(RelNode input) {
    var rowType = input.getRowType();
    var projects = input.getCluster().getRexBuilder().identityProjects(rowType);

    return new NamedColumnsProject(
        input.getCluster(), input.getTraitSet(), input, projects, rowType);
  }

  @Override
  public NamedColumnsProject copy(
      RelTraitSet traitSet, RelNode input, List<RexNode> projects, RelDataType rowType) {
    return new NamedColumnsProject(getCluster(), traitSet, input, projects, rowType);
  }
}
