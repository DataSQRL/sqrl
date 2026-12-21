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
package com.datasqrl.compile;

import static com.datasqrl.planner.util.SqrTableFunctionUtil.getTableFunctionFromPath;
import static com.datasqrl.server.graphql.TypeDefinitionRegistryUtil.getQueryType;
import static com.datasqrl.server.graphql.TypeDefinitionRegistryUtil.getSubscriptionType;

import com.datasqrl.canonicalizer.Name;
import com.datasqrl.canonicalizer.NamePath;
import com.datasqrl.compile.TestPlan.GraphqlQuery;
import com.datasqrl.planner.tables.SqrlTableFunction;
import com.datasqrl.server.ApiSources;
import graphql.language.Field;
import graphql.language.FragmentDefinition;
import graphql.language.FragmentSpread;
import graphql.language.InlineFragment;
import graphql.language.ObjectTypeDefinition;
import graphql.language.OperationDefinition;
import graphql.language.OperationDefinition.Operation;
import graphql.language.SelectionSet;
import graphql.parser.Parser;
import graphql.schema.idl.SchemaParser;
import graphql.schema.idl.TypeDefinitionRegistry;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;

/** The table functions that the snapshot of each test reads, from the fields of its operations. */
@RequiredArgsConstructor
class CoverageTestReads {

  private final List<SqrlTableFunction> functions;

  private record Reading(
      TypeDefinitionRegistry registry,
      Map<String, FragmentDefinition> fragments,
      Set<SqrlTableFunction> read) {}

  Map<String, List<SqrlTableFunction>> of(TestPlan plan, List<ApiSources> apis) {
    var schemas =
        apis.stream()
            .collect(
                Collectors.toMap(
                    ApiSources::version,
                    api -> new SchemaParser().parse(api.schema().getDefinition())));
    var reads = new TreeMap<String, Set<SqrlTableFunction>>();
    Stream.concat(plan.getQueries().stream(), plan.getSubscriptions().stream())
        .filter(GraphqlQuery::isSnapshot)
        .filter(query -> schemas.containsKey(query.getVersion()))
        .forEach(
            query -> {
              var registry = schemas.get(query.getVersion());
              var document = new Parser().parseDocument(query.getQuery());
              var operation =
                  new Reading(
                      registry,
                      document.getDefinitionsOfType(FragmentDefinition.class).stream()
                          .collect(
                              Collectors.toMap(FragmentDefinition::getName, Function.identity())),
                      reads.computeIfAbsent(query.getName(), name -> new LinkedHashSet<>()));
              document
                  .getDefinitionsOfType(OperationDefinition.class)
                  .forEach(
                      definition ->
                          rootType(definition, registry)
                              .ifPresent(
                                  root ->
                                      walk(
                                          definition.getSelectionSet(),
                                          root,
                                          Optional.empty(),
                                          operation)));
            });

    return reads.entrySet().stream()
        .collect(Collectors.toMap(Map.Entry::getKey, entry -> List.copyOf(entry.getValue())));
  }

  private static Optional<ObjectTypeDefinition> rootType(
      OperationDefinition definition, TypeDefinitionRegistry registry) {
    return definition.getOperation() == Operation.SUBSCRIPTION
        ? getSubscriptionType(registry)
        : Optional.of(getQueryType(registry));
  }

  private void walk(
      SelectionSet selections,
      ObjectTypeDefinition type,
      Optional<SqrlTableFunction> parent,
      Reading operation) {
    if (selections == null) {
      return;
    }
    for (var selection : selections.getSelections()) {
      if (selection instanceof Field field) {
        type.getFieldDefinitions().stream()
            .filter(definition -> definition.getName().equals(field.getName()))
            .findFirst()
            .ifPresent(
                definition -> {
                  var function = function(type, field.getName(), parent);
                  function.ifPresent(operation.read()::add);
                  operation
                      .registry()
                      .getType(definition.getType())
                      .filter(ObjectTypeDefinition.class::isInstance)
                      .map(ObjectTypeDefinition.class::cast)
                      .ifPresent(
                          child ->
                              walk(
                                  field.getSelectionSet(),
                                  child,
                                  function.or(() -> parent),
                                  operation));
                });
      } else if (selection instanceof InlineFragment fragment) {
        walk(fragment.getSelectionSet(), type, parent, operation);
      } else if (selection instanceof FragmentSpread spread
          && operation.fragments().containsKey(spread.getName())) {
        walk(
            operation.fragments().get(spread.getName()).getSelectionSet(), type, parent, operation);
      }
    }
  }

  private Optional<SqrlTableFunction> function(
      ObjectTypeDefinition type, String field, Optional<SqrlTableFunction> parent) {
    if (parent.isEmpty()) {
      return getTableFunctionFromPath(functions, NamePath.of(field));
    }
    var name = Name.system(field);
    return getTableFunctionFromPath(functions, NamePath.of(type.getName()).concat(name))
        .or(
            () ->
                getTableFunctionFromPath(functions, parent.get().getBaseTablePath().concat(name)));
  }
}
