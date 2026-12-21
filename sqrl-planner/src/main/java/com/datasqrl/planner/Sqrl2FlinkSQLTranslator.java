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
package com.datasqrl.planner;

import static com.datasqrl.config.SqrlConstants.FLINK_DEFAULT_CATALOG;
import static com.google.common.base.Preconditions.checkArgument;

import com.datasqrl.calcite.SqrlRexUtil;
import com.datasqrl.calcite.expand.RelationAliasExpander;
import com.datasqrl.config.PackageJson.CompilerConfig;
import com.datasqrl.config.SqrlConstants;
import com.datasqrl.config.WorkspacePaths;
import com.datasqrl.engine.stream.flink.FlinkCalciteParser;
import com.datasqrl.engine.stream.flink.FlinkSqlNodePlanner;
import com.datasqrl.engine.stream.flink.FlinkSqlNodes;
import com.datasqrl.engine.stream.flink.FlinkStreamEngine;
import com.datasqrl.engine.stream.flink.sql.RelToFlinkSql;
import com.datasqrl.error.ErrorCode;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.error.ErrorLabel;
import com.datasqrl.error.ErrorLocation.FileLocation;
import com.datasqrl.flinkrunner.stdlib.utils.AutoRegisterSystemFunction;
import com.datasqrl.io.schema.SchemaConversionResult;
import com.datasqrl.loaders.schema.SchemaLoader;
import com.datasqrl.plan.util.PrimaryKeyMap;
import com.datasqrl.planner.FlinkPhysicalPlan.Builder;
import com.datasqrl.planner.RelDataTypeParser.ParsedRelDataTypeResult;
import com.datasqrl.planner.analyzer.ComparedTypesValidator;
import com.datasqrl.planner.analyzer.SQRLLogicalPlanAnalyzer;
import com.datasqrl.planner.analyzer.SQRLLogicalPlanAnalyzer.ViewAnalysis;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.analyzer.TableOrFunctionAnalysis;
import com.datasqrl.planner.dag.plan.MutationTable.MutationTableBuilder;
import com.datasqrl.planner.hint.HintsAndDoc;
import com.datasqrl.planner.parser.NoLocationStatementParserException;
import com.datasqrl.planner.parser.ParsedObject;
import com.datasqrl.planner.parser.SqrlTableFunctionStatement.ParsedArgument;
import com.datasqrl.planner.parser.StatementParserException;
import com.datasqrl.planner.tables.FlinkConnectorConfigWrapper;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.planner.tables.SourceSinkTableAnalysis;
import com.datasqrl.planner.tables.SqrlFunctionParameter;
import com.datasqrl.planner.tables.SqrlTableFunction;
import com.datasqrl.planner.tags.TableTags;
import com.datasqrl.planner.tags.TagAnalyzer;
import com.datasqrl.planner.tags.TagDefinitions;
import com.datasqrl.planner.util.Documented.Documentation;
import com.datasqrl.server.MetadataType;
import com.datasqrl.server.exec.FlinkExecFunction;
import com.datasqrl.server.exec.FlinkExecFunctionFactory;
import com.datasqrl.util.CalciteUtil;
import com.datasqrl.util.FunctionUtil;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;
import lombok.SneakyThrows;
import lombok.With;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalTableFunctionScan;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.schema.FunctionParameter;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDynamicParam;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.advise.SqlAdvisor;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlMoniker;
import org.apache.calcite.sql.validate.SqlNameMatchers;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.sql.parser.ddl.SqlTableColumn;
import org.apache.flink.sql.parser.ddl.table.SqlCreateTable;
import org.apache.flink.sql.parser.ddl.table.SqlCreateTableLike;
import org.apache.flink.sql.parser.ddl.table.SqlTableLike;
import org.apache.flink.sql.parser.ddl.view.SqlAlterViewAs;
import org.apache.flink.sql.parser.ddl.view.SqlCreateView;
import org.apache.flink.sql.parser.dml.RichSqlInsert;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.bridge.java.internal.StreamTableEnvironmentImpl;
import org.apache.flink.table.api.internal.TableResultInternal;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.Column.ComputedColumn;
import org.apache.flink.table.catalog.Column.MetadataColumn;
import org.apache.flink.table.catalog.Column.PhysicalColumn;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UnresolvedIdentifier;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.operations.ddl.AlterViewAsOperation;
import org.apache.flink.table.operations.ddl.CreateCatalogFunctionOperation;
import org.apache.flink.table.operations.ddl.CreateTableOperation;
import org.apache.flink.table.operations.ddl.CreateViewOperation;
import org.apache.flink.table.planner.calcite.FlinkPlannerImpl;
import org.apache.flink.table.planner.calcite.FlinkRelBuilder;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.expressions.RexNodeExpression;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import org.apache.flink.table.planner.operations.SqlNodeToOperationConversion;
import org.apache.flink.table.planner.plan.ExecNodeGraphInternalPlan;
import org.apache.flink.table.planner.utils.RowLevelModificationContextUtils;
import org.apache.flink.table.types.CollectionDataType;
import org.apache.flink.table.types.DataType;

/**
 * This class acts as the "translator" between the {@link SqlScriptPlanner} and the Flink parser and
 * planner (and, by extension, Calcite).
 *
 * <p>In its role as the translator, this class does a number of things:
 *
 * <ul>
 *   <li>Provide access to the Flink planner and it's components like the FlinkRelBuilder and other
 *       planner classes that we need access to. In some cases, we need to use hacky reflection to
 *       get access because they are private
 *   <li>Parse strings to SqlNodes, and convert SqlNodes to RelNodes. And also the inverse: Convert
 *       RelNodes to SqlNodes and unparse SqlNodes to strings.
 *   <li>Handle the additional parsing logic that SQRL introduces for function argument signatures,
 *       as well as creating views, parsing CREATE TABLE statements and such. For created views and
 *       tables, it invokes the {@link SQRLLogicalPlanAnalyzer} to extract the information needed
 *       for the DAG construction.
 *   <li>Keeps track of everything we add to Flink the builder for the {@link FlinkPhysicalPlan}.
 * </ul>
 */
public class Sqrl2FlinkSQLTranslator implements AutoCloseable {

  private static final String SCHEMA_SUFFIX = "__schema";
  private static final Pattern FUNCTION_NAME = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");
  private static final String TEMP_VIEW_SUFFIX = "__view";

  private final RuntimeExecutionMode executionMode;
  private final boolean compileFlinkPlan;
  private final URLClassLoader udfClassLoader;
  private final StreamTableEnvironmentImpl tEnv;
  private final Supplier<FlinkPlannerImpl> validatorSupplier;
  private final SqrlFunctionCatalog sqrlFunctionCatalog;
  private final FlinkPhysicalPlan.Builder planBuilder;
  @Getter private final CatalogManager catalogManager;
  @Getter private final FlinkTypeFactory typeFactory;
  @Getter private final FlinkExecFunctionFactory execFnFactory;
  @Getter private final RelDataTypeParser relDataTypeParser;
  @Getter private final TagAnalyzer tagAnalyzer;
  private final FlinkInsertConflictPlanner insertConflictPlanner;
  private final FlinkSqlNodePlanner flinkSqlNodePlanner;
  private final RelationAliasExpander relationAliasExpander;
  private final ViewPlans viewPlans;

  @Getter private final Set<String> createdDatabases = new LinkedHashSet<>();
  @Getter private final TableAnalysisLookup tableLookup = new TableAnalysisLookup();

  /** Notified of each validated query */
  @Setter private PlannerListener listener = PlannerListener.NONE;

  /**
   * @param errors collects the errors in the tag definitions of the compiler configuration
   */
  public Sqrl2FlinkSQLTranslator(
      WorkspacePaths workspacePaths,
      FlinkStreamEngine flink,
      CompilerConfig compilerConfig,
      ErrorCollector errors) {
    this.executionMode = flink.getExecutionMode();
    this.compileFlinkPlan = compilerConfig.compileFlinkPlan();
    // Set up a StreamExecution Environment in Flink with configuration and access to jars
    var jarUrls = getUdfUrls(workspacePaths);
    // Create a UDF class loader and configure
    udfClassLoader = new URLClassLoader(jarUrls.toArray(new URL[0]), getClass().getClassLoader());

    // Init Flink config
    var config = flink.getBaseConfiguration();

    if (!jarUrls.isEmpty()) {
      config.set(
          PipelineOptions.CLASSPATHS,
          jarUrls.stream().map(URL::toString).collect(Collectors.toList()));
    }

    this.planBuilder = new Builder(config.clone());

    if (executionMode == RuntimeExecutionMode.STREAMING) {
      planBuilder.addInferredConfig(flink.getStreamingSpecificConfig());
    }

    // Set up table environment
    var sEnv = StreamExecutionEnvironment.getExecutionEnvironment(planBuilder.getConfig());
    var tEnvSettings =
        EnvironmentSettings.newInstance()
            .withConfiguration(planBuilder.getConfig())
            .withClassLoader(udfClassLoader)
            .build();
    this.tEnv = (StreamTableEnvironmentImpl) StreamTableEnvironment.create(sEnv, tEnvSettings);
    this.insertConflictPlanner = new FlinkInsertConflictPlanner(tEnv, planBuilder);

    // Extract a number of classes we need access to for planning
    this.validatorSupplier = ((PlannerBase) tEnv.getPlanner())::createFlinkPlanner;
    this.flinkSqlNodePlanner = new FlinkSqlNodePlanner(tEnv, validatorSupplier);
    this.relationAliasExpander = new RelationAliasExpander(flinkSqlNodePlanner);
    var planner = this.validatorSupplier.get();
    typeFactory = (FlinkTypeFactory) planner.getOrCreateSqlValidator().getTypeFactory();
    // Initialize function catalog (custom)
    sqrlFunctionCatalog = new SqrlFunctionCatalog(typeFactory);

    var plannerConfigBuilder =
        new FlinkPlannerConfigBuilder(
            compilerConfig,
            sqrlFunctionCatalog,
            planBuilder.getConfig(),
            insertConflictPlanner.getConflictProgram());
    this.tEnv.getConfig().setPlannerConfig(plannerConfigBuilder.build());
    this.catalogManager = tEnv.getCatalogManager();
    this.viewPlans = new ViewPlans(catalogManager);

    execFnFactory = new FlinkExecFunctionFactory(tEnv.getConfig());
    relDataTypeParser = new RelDataTypeParser(this);
    tagAnalyzer =
        new TagAnalyzer(
            TagDefinitions.from(
                compilerConfig.getTags(),
                this::parseColumnType,
                errors.withConfig(SqrlConstants.PACKAGE_JSON)));

    // Register SQRL standard library functions
    ServiceLoader<AutoRegisterSystemFunction> standardLibraryFunctions =
        ServiceLoader.load(AutoRegisterSystemFunction.class);
    standardLibraryFunctions.forEach(
        fct ->
            this.addUserDefinedFunction(
                FunctionUtil.getFunctionName(fct.getClass()).getDisplay(),
                fct.getClass().getName(),
                true));
  }

  /** Parses a column type, e.g. {@code STRING NOT NULL}, throws if the type is invalid. */
  private RelDataType parseColumnType(String type) {
    var fields =
        relDataTypeParser.parseToRelDataType(
            new ParsedObject<>("`column` " + type, FileLocation.START));
    checkArgument(fields.size() == 1, "Expected a single type: %s", type);
    return fields.get(0).field().getType();
  }

  @Override
  @SneakyThrows
  public void close() {
    udfClassLoader.close();
    catalogManager.close();
  }

  public SqrlRexUtil getRexUtil() {
    return new SqrlRexUtil(typeFactory);
  }

  /** Parses a SQL statement and expands bare relation aliases in SELECT lists. */
  public SqlNode parseSQL(String sqlStatement) {
    var sqlNode = FlinkCalciteParser.parseSql(sqlStatement, tEnv);

    return relationAliasExpander.expand(sqlNode);
  }

  /** Returns whether the Flink plan writes into any table. */
  public boolean hasInserts() {
    return planBuilder.hasSink();
  }

  /**
   * Suggests how a query can be completed at a position, from the tables and functions that have
   * been planned.
   *
   * @param sql the query
   * @param cursor the position in the query
   * @param replaced receives the part of the query before the position that the suggestions
   *     replace, e.g. a partially typed name
   * @return the suggested names
   */
  public List<SqlMoniker> getCompletionHints(String sql, int cursor, String[] replaced) {
    var planner = validatorSupplier.get();
    return new SqlAdvisor(planner.getSqlAdvisorValidator(), planner.config().getParserConfig())
        .getCompletionHints(sql, cursor, replaced);
  }

  /** The names of the functions that can be called in SQL, built-in and user-defined. */
  public List<String> listFunctions() {
    var names = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
    // Built-in functions are defined by Flink or, for older ones, as Calcite operators. Flink's
    // definitions of Table API functions (e.g. `lowerCase`) only have a name, not a SQL name.
    BuiltInFunctionDefinitions.getDefinitions().stream()
        .filter(definition -> !definition.isInternal())
        .filter(
            definition ->
                !definition.getSqlName().equals(definition.getName().toUpperCase())
                    || definition.getSqlName().equals(definition.getName()))
        .map(BuiltInFunctionDefinition::getSqlName)
        .filter(name -> FUNCTION_NAME.matcher(name).matches() && !name.startsWith("AGG_"))
        .forEach(names::add);
    var operators =
        FlinkSqlOperatorTable.instance(executionMode == RuntimeExecutionMode.BATCH)
            .getOperatorList();
    for (var operator : operators) {
      var syntax = operator.getSyntax();
      if (operator instanceof SqlFunction
          && (syntax == SqlSyntax.FUNCTION
              || syntax == SqlSyntax.FUNCTION_ID
              || syntax == SqlSyntax.FUNCTION_STAR)
          && FUNCTION_NAME.matcher(operator.getName()).matches()) {
        names.add(operator.getName());
      }
    }
    names.addAll(Arrays.asList(tEnv.listUserDefinedFunctions()));
    return List.copyOf(names);
  }

  /**
   * The signatures of a function that can be called in SQL, each as the descriptions of its
   * parameters, e.g. {@code [<CHARACTER_STRING>, <INTEGER_NUMERIC>]} of {@code LEFT}.
   */
  public List<List<String>> functionSignatures(String name) {
    var signatures = new ArrayList<List<String>>();
    try {
      ((PlannerBase) tEnv.getPlanner())
          .getFlinkContext()
          .getFunctionCatalog()
          .lookupFunction(UnresolvedIdentifier.of(name))
          .ifPresent(
              function -> {
                var definition = function.getDefinition();
                var inference = definition.getTypeInference(catalogManager.getDataTypeFactory());
                // A function with one fixed signature, like most user-defined functions, declares
                // its arguments, and its input type strategy is only a wildcard
                var arguments = inference.getStaticArguments();
                if (arguments.isPresent()) {
                  signatures.add(
                      arguments.get().stream()
                          .map(
                              argument ->
                                  argument.getName()
                                      + argument.getDataType().map(type -> " " + type).orElse(""))
                          .toList());
                  return;
                }
                inference
                    .getInputTypeStrategy()
                    .getExpectedSignatures(definition)
                    .forEach(
                        signature ->
                            signatures.add(
                                signature.getArguments().stream()
                                    .map(
                                        argument ->
                                            argument.getName().map(n -> n + " ").orElse("")
                                                + argument.getType())
                                    .toList()));
              });
    } catch (RuntimeException e) {
      // Functions that are only defined as Calcite operators have no type inference
    }
    if (!signatures.isEmpty()) {
      return signatures;
    }
    // Calcite describes signatures as e.g. 'LEFT(<CHARACTER>, <INTEGER>)', one per line
    for (var operator :
        FlinkSqlOperatorTable.instance(executionMode == RuntimeExecutionMode.BATCH)
            .getOperatorList()) {
      if (!(operator instanceof SqlFunction) || !operator.getName().equalsIgnoreCase(name)) {
        continue;
      }
      try {
        for (var line : operator.getAllowedSignatures().split("\n")) {
          var start = line.indexOf('(');
          var end = line.lastIndexOf(')');
          if (start >= 0 && end > start) {
            var parameters = line.substring(start + 1, end).strip();
            signatures.add(
                parameters.isEmpty()
                    ? List.of()
                    : List.of(parameters.split(",\\s*(?![^(<]*[)>])")));
          }
        }
      } catch (RuntimeException e) {
        // The operator does not describe its signatures
      }
      if (!signatures.isEmpty()) {
        break;
      }
    }
    return signatures.stream().distinct().toList();
  }

  /** The class of a user-defined function, e.g. {@code com.myudf.MyScalarFunction}. */
  public Optional<String> functionClass(String name) {
    return ((PlannerBase) tEnv.getPlanner())
        .getFlinkContext()
        .getFunctionCatalog()
        .lookupFunction(UnresolvedIdentifier.of(name))
        .map(function -> function.getDefinition())
        .filter(UserDefinedFunction.class::isInstance)
        .map(definition -> definition.getClass().getName());
  }

  /**
   * Builds the statement set and compiles the plan for Flink which is the final component needed
   * for the {@link FlinkPhysicalPlan}.
   *
   * @return
   */
  public FlinkPhysicalPlan compileFlinkPlan() {
    viewPlans.restoreViews();
    var execute = planBuilder.getExecuteStatements();

    if (executionMode != RuntimeExecutionMode.BATCH && execute.size() > 1) {
      throw new UnsupportedOperationException("Multiple batches are only supported in BATCH mode");
    }

    var compiledPlan = Optional.<ExecNodeGraphInternalPlan>empty();
    if (executionMode == RuntimeExecutionMode.STREAMING
        && (compileFlinkPlan || insertConflictPlanner.hasPendingInserts())) {

      var finalPlan = insertConflictPlanner.compilePlan();
      if (compileFlinkPlan) {
        compiledPlan = Optional.of(finalPlan);
      }
    } else {
      insertConflictPlanner.resolve();
    }

    execute = planBuilder.getExecuteStatements();
    var insert = RelToFlinkSql.convertToSqlString(execute);

    planBuilder.add(execute, insert);
    return planBuilder.build(compiledPlan);
  }

  /**
   * Analyzes a view definition with the {@link SQRLLogicalPlanAnalyzer} to produce a {@link
   * ViewAnalysis}. There is some additional complexity around extracting the query from the view
   * definition and removing the top level sort (if present) since we don't want to execute that in
   * Flink but instead pull it up to the database to execute at query time.
   *
   * @param viewDef
   * @param removeTopLevelSort
   * @param hintsAndDoc
   * @param errors
   * @return
   */
  public ViewAnalysis analyzeView(
      SqlNode viewDef, boolean removeTopLevelSort, HintsAndDoc hintsAndDoc, ErrorCollector errors) {
    var flinkPlanner = this.validatorSupplier.get();

    var validated = flinkPlanner.validate(viewDef);
    RowLevelModificationContextUtils.clearContext();
    final SqlNode query;
    final String viewName;
    if (validated instanceof SqlCreateView view) {
      query = view.getQuery();
      viewName = view.getName().toString();
    } else if (validated instanceof SqlAlterViewAs as) {
      query = as.getNewQuery();
      viewName = as.getOperator().getNameAsId().toString();
    } else {
      throw new UnsupportedOperationException("Unexpected SQLnode: " + validated);
    }
    var validator = flinkPlanner.getOrCreateSqlValidator();
    var validatedQuery = validator.validate(query);
    listener.queryValidated(validatedQuery, validator);
    var referencedViews = getReferencedViews(validatedQuery, validator);
    var relRoot = flinkPlanner.rel(validatedQuery);
    var relBuilder = flinkSqlNodePlanner.getRelBuilder(flinkPlanner);
    var relNode = relRoot.rel;
    var topLevelSort = Optional.<Sort>empty();
    if (removeTopLevelSort) {
      var missingSorts = new HashSet<>(relNode.getRowType().getFieldNames());
      relRoot.validatedRowType.getFieldNames().forEach(missingSorts::remove);
      errors.checkFatal(
          missingSorts.isEmpty(),
          ErrorCode.MISSING_SORT_COLUMN,
          "All sort columns must be part of the SELECT clause for table definitions, missing: %s",
          missingSorts);
      if (relNode instanceof Sort sort) {
        // Remove top-level sort and attach it to TableAnalysis later
        topLevelSort = Optional.of(sort);
        relNode = sort.getInput();
      } else {
        errors.warn("Expected top-level sort on relnode: %s", relNode.explain());
      }
    } else {
      /* We keep the sort (e.g. for table functions), but Calcite projects any ORDER BY key that is
      not in the SELECT clause into the sort's input. Trim those again so the result type stays the
      declared one - otherwise the extra columns show up in the API and base table (and hence
      relationship) inference fails because the row types no longer match. */
      relNode = relRoot.project();
    }

    var analyzer =
        new SQRLLogicalPlanAnalyzer(
            relNode, tableLookup, viewName, referencedViews, relBuilder, flinkPlanner, errors);

    var viewAnalysis = analyzer.analyze(hintsAndDoc);
    viewAnalysis.tableAnalysis().topLevelSort(topLevelSort);

    return viewAnalysis;
  }

  private Set<ObjectIdentifier> getReferencedViews(SqlNode query, SqlValidator validator) {
    query = removeSort(query);
    if (!(query instanceof SqlSelect select)) {
      return Set.of();
    }
    var source = select.getFrom();
    if (source instanceof org.apache.calcite.sql.SqlBasicCall call
        && call.getKind() == SqlKind.AS) {
      source = call.operand(0);
    }
    if (source instanceof SqlIdentifier identifier) {
      var namespace = validator.getNamespace(identifier);
      if (namespace != null && namespace.getTable() != null) {
        var names = namespace.getTable().getQualifiedName();
        var view =
            tableLookup.lookupView(ObjectIdentifier.of(names.get(0), names.get(1), names.get(2)));
        if (view != null) {
          return Set.of(view.getObjectIdentifier());
        }
      }
    }
    return Set.of();
  }

  public List<String> setDatabase(String databaseName, boolean withCatalog) {
    var allStmts = new ArrayList<String>();
    if (withCatalog) {
      var stmt = "USE CATALOG `%s`;".formatted(FLINK_DEFAULT_CATALOG);
      executeSQL(stmt);
      allStmts.add(stmt);
    }

    if (createdDatabases.add(databaseName)) {
      var stmt = "CREATE DATABASE IF NOT EXISTS `%s`;".formatted(databaseName);
      executeSQL(stmt);
      allStmts.add(stmt);
    }

    var stmt = "USE `%s`;".formatted(databaseName);
    executeSQL(stmt);
    allStmts.add(stmt);

    return allStmts;
  }

  public FlinkRelBuilder getTableScan(ObjectIdentifier identifier) {
    return getTableScan(identifier, List.of());
  }

  public FlinkRelBuilder getTableScan(ObjectIdentifier identifier, List<RelHint> hints) {
    var flinkPlanner = this.validatorSupplier.get();
    var relBuilder = flinkSqlNodePlanner.getRelBuilder(flinkPlanner);
    var catalog = flinkSqlNodePlanner.getCalciteCatalog(flinkPlanner);
    relBuilder.push(
        LogicalTableScan.create(
            flinkPlanner.cluster(), catalog.getTableForMember(identifier.toList()), hints));
    return relBuilder;
  }

  public SqlNode getQueryFromView(SqlNode viewDef) {
    return viewDef instanceof SqlCreateView scv
        ? scv.getQuery()
        : ((SqlAlterViewAs) viewDef).getNewQuery();
  }

  /**
   * Creates a new view with the updated query
   *
   * @param updatedQuery
   * @param viewDef
   * @return
   */
  public SqlNode updateViewQuery(SqlNode updatedQuery, SqlNode viewDef) {
    if (viewDef instanceof SqlCreateView createView) {
      return updatedQuery == createView.getQuery()
          ? createView
          : new SqlCreateView(
              createView.getParserPosition(),
              createView.getName(),
              createView.getFieldList(),
              updatedQuery,
              createView.getReplace(),
              createView.isTemporary(),
              createView.isIfNotExists(),
              FlinkSqlNodes.createStringLiteral(createView.getComment()),
              null);
    } else {
      var alterView = (SqlAlterViewAs) viewDef;
      return updatedQuery == alterView.getNewQuery()
          ? alterView
          : new SqlAlterViewAs(
              alterView.getParserPosition(), alterView.getOperator().getNameAsId(), updatedQuery);
    }
  }

  /**
   * Adds a view to Flink and produces the {@link TableAnalysis} for the planner and the DAG.
   *
   * @param originalSql
   * @param hintsAndDoc
   * @param mustDeclareTags whether the view must declare the tags it inherits, see {@link
   *     TagAnalyzer}
   * @param errors
   * @return
   */
  public TableAnalysis addView(
      String originalSql, HintsAndDoc hintsAndDoc, boolean mustDeclareTags, ErrorCollector errors) {
    var viewDef = parseSQL(originalSql);
    checkArgument(
        viewDef instanceof SqlCreateView || viewDef instanceof SqlAlterViewAs,
        "Unexpected view definition: " + viewDef);
    /* Stage 1: Query rewriting
     In this stage, we try to pull up/out any operators that we want to rewrite as we plan the DAG.
     We attach those to the TableAnalysis so they can be re-attached during DAG planning.
     Note, that the actual "pulling out" happens during RelNode analysis
     in stage 2. In stage 1, we just finalize the SqlNode that gets passed to Flink.
     Step 1.1: If query has a top level order, we pull it out, so we can later add it to the query if necessary.
    */
    final var originalQuery = getQueryFromView(viewDef);
    final var query = removeSort(originalQuery);
    var removedSort = originalQuery != query;
    final var rewrittenViewDef = updateViewQuery(query, viewDef);
    // Flink skips CREATE VIEW IF NOT EXISTS of an existing view, which then keeps its own plan
    var keepsExistingView =
        rewrittenViewDef instanceof SqlCreateView createView
            && createView.isIfNotExists()
            && catalogManager.getTable(qualifyIdentifier(createView.getName())).isPresent();
    // Add the view to Flink using the rewritten SqlNode from stage 1.
    var op = executeSqlNode(rewrittenViewDef);
    ObjectIdentifier identifier;
    if (op instanceof AlterViewAsOperation operation) {
      identifier = operation.getViewIdentifier();
      tableLookup.removeView(identifier); // remove previously planned view
    } else if (op instanceof CreateViewOperation operation) {
      identifier = operation.getViewIdentifier();
    } else {
      throw new UnsupportedOperationException(op.getClass().toString());
    }

    /* Stage 2: Analyze the RelNode/RelRoot
       - pull out top-level sort
     NOTE: Flink modifies the SqlSelect node during validation, so we have to re-create it from the original SQL
    */
    try {
      var viewDef2 = parseSQL(originalSql);
      var viewAnalysis = analyzeView(viewDef2, removedSort, hintsAndDoc, errors);
      var tableAnalysis =
          buildWithTags(
              viewAnalysis.tableAnalysis().objectIdentifier(identifier).originalSql(originalSql),
              mustDeclareTags,
              errors);
      tableLookup.registerTable(tableAnalysis);
      if (!keepsExistingView) {
        // The analyzed plan is the view's query without its top-level sort, as Flink expands it
        viewPlans.reuse(identifier, viewAnalysis.originalRelnode());
      }

      return tableAnalysis;
    } catch (RuntimeException e) {
      if (op instanceof CreateViewOperation) {
        removeFailedView(identifier, e);
      }
      throw e;
    }
  }

  /**
   * Removes a view that {@link #addView} added, when its table failed. The statements that use the
   * table then fail because it is not found, instead of being planned on a table that the planner
   * does not know.
   *
   * @param failure the error of the table, which stays the error that is reported. If the view
   *     cannot be removed, that error is added to it as suppressed.
   */
  public void removeFailedView(ObjectIdentifier identifier, Throwable failure) {
    try {
      // Flink does not drop a view while a temporary view shadows it
      viewPlans.forget(identifier);
      catalogManager.dropView(identifier, true);
      tableLookup.removeView(identifier);
    } catch (RuntimeException e) {
      failure.addSuppressed(e);
    }
  }

  /** Analyzes an independent copy and binds the output query's tables for deferred execution. */
  public TableAnalysis analyzeInsertQuery(
      SqlNode query, ObjectIdentifier identifier, HintsAndDoc hintsAndDoc, ErrorCollector errors) {

    var originalSql = RelToFlinkSql.convertToString(query);
    // Validation can replace the root as well as mutate nodes (notably ORDER BY).
    var analysisQuery = FlinkSqlNodes.copyQuery(query);
    var flinkPlanner = validatorSupplier.get();
    var validator = flinkPlanner.getOrCreateSqlValidator();
    var validatedQuery = validator.validate(analysisQuery);
    listener.queryValidated(validatedQuery, validator);
    FlinkSqlNodes.bindTableNames(query, validatedQuery, validator);
    var referencedViews = getReferencedViews(validatedQuery, validator);
    var relRoot = flinkPlanner.rel(validatedQuery);
    var analyzer =
        new SQRLLogicalPlanAnalyzer(
            relRoot.project(),
            tableLookup,
            identifier.getObjectName(),
            referencedViews,
            flinkSqlNodePlanner.getRelBuilder(flinkPlanner),
            flinkPlanner,
            errors);

    var builder =
        analyzer
            .analyze(hintsAndDoc)
            .tableAnalysis()
            .objectIdentifier(identifier)
            .originalSql(originalSql);

    // The query carries the tags it inherits, the target table must declare them (checkWriteTags)
    return buildWithTags(builder, false, errors);
  }

  /**
   * Builds the table analysis with its effective tags.
   *
   * @param mustDeclareTags whether the table must declare the tags it inherits
   */
  private TableAnalysis buildWithTags(
      TableAnalysis.TableAnalysisBuilder builder, boolean mustDeclareTags, ErrorCollector errors) {

    var tags = tagAnalyzer.analyze(builder.build(), mustDeclareTags, errors);
    return builder.tags(tags).build();
  }

  /**
   * Validates that a created table declares the tags of the data that {@code INSERT INTO} or {@code
   * EXPORT} writes into it, see {@link TagAnalyzer#checkWrite}. Only tables that other tables read
   * or that the pipeline manages, i.e. mutation tables, are checked: the data written into an
   * external table that nothing reads leaves the pipeline.
   *
   * @param tableId the created table that is written into
   * @param inputs the tables the written data is computed from
   */
  public void checkWriteTags(
      ObjectIdentifier tableId,
      List<? extends TableOrFunctionAnalysis> inputs,
      ErrorCollector errors) {

    var table = tableLookup.lookupSourceTable(tableId);
    var mutation = table.getSourceSinkTable().map(SourceSinkTableAnalysis::mutationDefinition);
    if (mutation.isPresent() || tableLookup.lookupView(tableId) != null) {
      // The name of a mutation table is the name in its statement, without an export suffix
      var name = mutation.map(m -> m.getName().getDisplay()).orElse(table.getName());
      tagAnalyzer.checkWrite(name, table.getTags(), inputs, errors);
    }
  }

  public ObjectIdentifier getInsertTarget(RichSqlInsert insert) {
    return qualifyIdentifier((SqlIdentifier) insert.getTargetTableID());
  }

  private SqlNode removeSort(SqlNode sqlNode) {
    if (sqlNode instanceof SqlOrderBy by) {
      return by.query;
    }
    return sqlNode;
  }

  /**
   * Parses a {@link SqrlTableFunction} definition and analyzes the result. It invokes {@link
   * #analyzeView(SqlNode, boolean, HintsAndDoc, ErrorCollector)} and in addition contains the logic
   * for resolving the function arguments and their types.
   *
   * @param identifier
   * @param originalSql
   * @param arguments
   * @param argumentIndexMap
   * @param hintsAndDoc
   * @param mustDeclareTags whether the function must declare the tags it inherits
   * @param errors
   * @return
   */
  public SqrlTableFunction.SqrlTableFunctionBuilder resolveSqrlTableFunction(
      ObjectIdentifier identifier,
      String originalSql,
      List<ParsedArgument> arguments,
      Map<Integer, Integer> argumentIndexMap,
      HintsAndDoc hintsAndDoc,
      boolean mustDeclareTags,
      ErrorCollector errors) {

    var parameters = getFunctionParameters(arguments);
    // Analyze Query
    var funcDef2 = parseSQL(originalSql);
    var declaredTypes = castParametersToDeclaredTypes(funcDef2, arguments, argumentIndexMap);
    var viewAnalysis = analyzeView(funcDef2, false, hintsAndDoc, errors);
    // Remap parameters in query so the RexDynamicParam point directly at the function parameter by
    // index
    var updateParameters =
        viewAnalysis
            .relNode()
            .accept(new DynamicParameterReplacer(argumentIndexMap, declaredTypes));
    ComparedTypesValidator.checkParameters(updateParameters, arguments, errors);
    var tblBuilder = viewAnalysis.tableAnalysis();
    tblBuilder.collapsedRelnode(updateParameters);
    tblBuilder.objectIdentifier(identifier);
    tblBuilder.originalSql(originalSql);
    var tableAnalysis = buildWithTags(tblBuilder, mustDeclareTags, errors);
    // Build table function
    return SqrlTableFunction.builder()
        .functionAnalysis(tableAnalysis)
        .parameters(parameters)
        .limit(CalciteUtil.getLimit(updateParameters));
  }

  public SqrlTableFunction.SqrlTableFunctionBuilder resolveSqrlPassThroughTableFunction(
      ObjectIdentifier identifier,
      String originalSql,
      List<ParsedArgument> arguments,
      ParsedObject<String> returnType,
      List<TableOrFunctionAnalysis> fromTables,
      HintsAndDoc hintsAndDoc,
      boolean mustDeclareTags,
      ErrorCollector errors) {

    var parameters = getFunctionParameters(arguments);

    var parsedReturnType = relDataTypeParser.parseToRelDataType(returnType);
    var returnDataType =
        CalciteUtil.getRelTypeBuilder(typeFactory)
            .addAll(parsedReturnType.stream().map(ParsedRelDataTypeResult::field).toList())
            .build();
    // use values relnode from return type
    var values = flinkSqlNodePlanner.getRelBuilder(null).values(returnDataType).build();
    var tableAnalysis =
        buildWithTags(
            TableAnalysis.builder()
                .objectIdentifier(identifier)
                .originalSql(originalSql)
                .originalRelnode(values)
                .collapsedRelnode(values)
                .hints(hintsAndDoc.hints())
                .documentation(hintsAndDoc.getDocumentation())
                .errors(errors)
                .fromTables(fromTables),
            mustDeclareTags,
            errors);

    return SqrlTableFunction.builder()
        .functionAnalysis(tableAnalysis)
        .parameters(parameters)
        .passthrough(true)
        .limit(Optional.empty());
  }

  /**
   * Casts the parameters in a table function's query to their declared types, since the validator
   * infers a parameter's type from its use and fails where nothing types it, as in {@code ROUND(:x,
   * 2)}. A parameter compared with a value isn't cast: it takes the value's type, so the column is
   * compared without a cast and its index stays usable. Non-atomic parameters keep the inferred
   * type.
   *
   * @param query the parsed query, changed in place
   * @param arguments the signature's arguments, by index
   * @param argumentIndexMap the index of each parameter in the query, mapped to its argument
   * @return the declared types of the parameters, by their index in the query
   */
  private static Map<Integer, RelDataType> castParametersToDeclaredTypes(
      SqlNode query, List<ParsedArgument> arguments, Map<Integer, Integer> argumentIndexMap) {
    var declaredTypes = new HashMap<Integer, RelDataType>();
    argumentIndexMap.forEach(
        (parameterIndex, argumentIndex) -> {
          var type = arguments.get(argumentIndex).getResolvedRelDataType();
          if (SqlTypeUtil.isAtomic(type)) {
            declaredTypes.put(parameterIndex, type);
          }
        });
    castParameters(query, declaredTypes);
    return declaredTypes;
  }

  private static void castParameters(SqlNode node, Map<Integer, RelDataType> declaredTypes) {
    if (node instanceof SqlNodeList list) {
      for (var i = 0; i < list.size(); i++) {
        var child = list.get(i);
        var cast = castParameter(child, declaredTypes);
        if (cast.isPresent()) {
          list.set(i, cast.get());
        } else {
          castParameters(child, declaredTypes);
        }
      }
    } else if (node instanceof SqlCall call) {
      var operands = call.getOperandList();
      for (var i = 0; i < operands.size(); i++) {
        var operand = operands.get(i);
        if (isOffsetOrFetch(call, operand) || isComparedWithValue(call, operand)) {
          continue;
        }
        var cast = castParameter(operand, declaredTypes);
        if (cast.isPresent()) {
          call.setOperand(i, cast.get());
        } else {
          castParameters(operand, declaredTypes);
        }
      }
    }
  }

  private static Optional<SqlNode> castParameter(
      SqlNode node, Map<Integer, RelDataType> declaredTypes) {
    if (!(node instanceof SqlDynamicParam parameter)
        || !declaredTypes.containsKey(parameter.getIndex())) {
      return Optional.empty();
    }
    var type = declaredTypes.get(parameter.getIndex());
    var typeSpec = SqlTypeUtil.convertTypeToSpec(type).withNullable(type.isNullable());
    return Optional.of(
        SqlStdOperatorTable.CAST.createCall(parameter.getParserPosition(), parameter, typeSpec));
  }

  /** Whether the operand is a parameter that the call compares with a non-parameter value. */
  private static boolean isComparedWithValue(SqlCall call, SqlNode operand) {
    return operand instanceof SqlDynamicParam
        && call.getKind().belongsTo(SqlKind.BINARY_COMPARISON)
        && call.getOperandList().stream()
            .anyMatch(other -> other != operand && !(other instanceof SqlDynamicParam));
  }

  /** Whether the operand is the call's OFFSET or FETCH, which can't be a cast. */
  private static boolean isOffsetOrFetch(SqlCall call, SqlNode operand) {
    if (call instanceof SqlSelect select) {
      return operand == select.getOffset() || operand == select.getFetch();
    }
    if (call instanceof SqlOrderBy orderBy) {
      return operand == orderBy.offset || operand == orderBy.fetch;
    }
    return false;
  }

  private static List<FunctionParameter> getFunctionParameters(List<ParsedArgument> args) {

    return args.stream()
        .map(
            parsedArg ->
                new SqrlFunctionParameter(
                    parsedArg.getName().get(),
                    "",
                    parsedArg.getIndex(),
                    parsedArg.getResolvedRelDataType(),
                    parsedArg.isParentField(),
                    parsedArg.getResolvedMetadata(),
                    parsedArg.getExecFunction()))
        .collect(Collectors.toList());
  }

  /**
   * Adds {@link SqrlTableFunction} for internally defined table access functions in the {@link
   * SqlScriptPlanner}.
   *
   * @param identifier
   * @param relNode
   * @param parameters
   * @param baseTable
   * @return
   */
  public SqrlTableFunction.SqrlTableFunctionBuilder addSqrlTableFunction(
      ObjectIdentifier identifier,
      RelNode relNode,
      List<FunctionParameter> parameters,
      TableAnalysis baseTable) {
    var sql = RelToFlinkSql.convertToString(RelToFlinkSql.convertToSqlNode(relNode));
    var tableAnalysis =
        TableAnalysis.builder()
            .originalRelnode(relNode)
            .originalSql(sql)
            .type(baseTable.getType())
            .primaryKey(baseTable.getPrimaryKey())
            .optionalBaseTable(Optional.of(baseTable.getBaseTable()))
            .streamRoot(baseTable.getStreamRoot())
            .fromTables(List.of(baseTable))
            .hints(baseTable.getHints())
            .documentation(baseTable.getDocumentation())
            .tags(baseTable.getTags())
            .errors(baseTable.getErrors())
            .tableStatistic(baseTable.getTableStatistic())
            .collapsedRelnode(relNode)
            .objectIdentifier(identifier)
            .build();

    return SqrlTableFunction.builder()
        .functionAnalysis(tableAnalysis)
        .parameters(parameters)
        .limit(baseTable.getLimit());
  }

  /**
   * Replaces Dynamic Parameters to use their argument index from the function signature. Apache
   * Calcite does not support dynamic parameter indexes in the parser, so all parameters are `?`. We
   * iterate through them and map them back to the index of the parameter from the signature.
   *
   * <p>It also turns a cast from {@link #castParametersToDeclaredTypes} into a parameter of the
   * cast's type.
   */
  @AllArgsConstructor
  private static class DynamicParameterReplacer extends RelShuttleImpl {

    final Map<Integer, Integer> argumentIndexMap;
    final Map<Integer, RelDataType> declaredTypes;
    final RexShuttle rexShuttle =
        new RexShuttle() {
          @Override
          public RexNode visitCall(RexCall call) {
            if (call.getKind() == SqlKind.CAST
                && call.getOperands().get(0) instanceof RexDynamicParam parameter
                && declaredTypes.containsKey(parameter.getIndex())
                && SqlTypeUtil.equalSansNullability(
                    call.getType(), declaredTypes.get(parameter.getIndex()))) {
              return new RexDynamicParam(
                  call.getType(), argumentIndexMap.get(parameter.getIndex()));
            }
            return super.visitCall(call);
          }

          @Override
          public RexNode visitDynamicParam(RexDynamicParam dynamicParam) {
            int newIndex = argumentIndexMap.get(dynamicParam.getIndex());
            if (newIndex != dynamicParam.getIndex()) {
              return new RexDynamicParam(dynamicParam.getType(), newIndex);
            } else {
              return dynamicParam;
            }
          }

          @Override
          public RexNode visitSubQuery(RexSubQuery subQuery) {
            var rewritten = subQuery.rel.accept(DynamicParameterReplacer.this);
            var rewrittenSubQuery = subQuery.clone(rewritten);
            return super.visitSubQuery(rewrittenSubQuery);
          }
        };

    @Override
    public RelNode visit(RelNode other) {
      if (other instanceof LogicalTableFunctionScan scan) {
        return visit(scan);
      }
      return super.visit(other);
    }

    @Override
    public RelNode visit(TableFunctionScan scan) {
      var call = (RexCall) scan.getCall().accept(rexShuttle);
      return scan.copy(
          scan.getTraitSet(),
          scan.getInputs(),
          call,
          scan.getElementType(),
          scan.getRowType(),
          scan.getColumnMappings());
    }

    @Override
    protected RelNode visitChild(RelNode parent, int i, RelNode child) {
      if (i == 0) {
        parent = parent.accept(rexShuttle);
      }
      return super.visitChild(parent, i, child);
    }
  }

  public void registerSqrlTableFunction(SqrlTableFunction function) {
    sqrlFunctionCatalog.addFunction(function);
  }

  @FunctionalInterface
  public interface MutationBuilder {
    MutationTableBuilder createMutation(
        String origTableName, FlinkTableBuilder tableBuilder, RelDataType dataType);
  }

  public AddTableResult createTableWithSchema(
      Function<String, String> tableNameModifier,
      String tableDefinition,
      SchemaLoader schemaLoader,
      Optional<MutationBuilder> mutationBuilder,
      HintsAndDoc hintsAndDoc,
      ErrorCollector errors) {
    var result =
        addTable(
            tableNameModifier, tableDefinition, schemaLoader, mutationBuilder, hintsAndDoc, errors);
    return result.withSourceView(Optional.of(addSourceTable(result, errors)));
  }

  public AddTableResult addExternalExport(
      Function<String, String> tableNameModifier,
      String tableDefinition,
      SchemaLoader schemaLoader,
      Optional<MutationBuilder> mutationBuilder,
      HintsAndDoc hintsAndDoc,
      ErrorCollector errors) {

    var result =
        addTable(
            tableNameModifier, tableDefinition, schemaLoader, mutationBuilder, hintsAndDoc, errors);
    checkRequiredColumns(result, errors);

    return result;
  }

  public AddTableResult createTable(
      String tableDefinition,
      Optional<MutationBuilder> mutationBuilder,
      SchemaLoader schemaLoader,
      HintsAndDoc hintsAndDoc,
      ErrorCollector errors) {
    var result =
        addTable(
            Function.identity(),
            tableDefinition,
            schemaLoader,
            mutationBuilder,
            hintsAndDoc,
            errors);
    if (result.isSourceTable()) {
      return result.withSourceView(Optional.of(addSourceTable(result, errors)));
    }
    checkRequiredColumns(result, errors);
    return result;
  }

  /**
   * Validates that a created table has the columns that its declared tags require. Only needed for
   * a table without a covering view, i.e. a table that is only written into, since the analysis of
   * the covering view validates them otherwise, see {@link #addSourceTable}.
   */
  private void checkRequiredColumns(AddTableResult result, ErrorCollector errors) {
    var table = result.tableAnalysis();
    var schema = table.getSourceSinkTable().orElseThrow().schema();
    tagAnalyzer.checkRequiredColumns(
        result.statementName(),
        () ->
            typeFactory.createFieldTypeFromLogicalType(
                schema.toSourceRowDataType().getLogicalType()),
        table.getTags(),
        errors);
  }

  private HintsAndDoc updateDocumentationFromLike(
      ObjectIdentifier tableId, SqlCreateTable createdTable, HintsAndDoc hintsAndDoc) {
    createTableDocumentation.put(tableId, hintsAndDoc.doc());
    // check if we should inherit doc-string from LIKE table
    if (createdTable instanceof SqlCreateTableLike createTableLike) {
      var sourceTable = createTableLike.getTableLike().getSourceTable();
      ObjectIdentifier oid = qualifyIdentifier(sourceTable);
      if (createTableDocumentation.containsKey(oid)) {
        hintsAndDoc = hintsAndDoc.updateDocsIfAbsent(createTableDocumentation.get(oid));
      }
    }
    return hintsAndDoc;
  }

  public SqlCreateView createScanView(String viewName, ObjectIdentifier id) {
    return FlinkSqlNodes.createView(
        viewName, FlinkSqlNodes.selectAllFromTable(FlinkSqlNodes.identifier(id)));
  }

  ObjectIdentifier qualifyIdentifier(SqlIdentifier identifier) {
    return catalogManager.qualifyIdentifier(UnresolvedIdentifier.of(identifier.names));
  }

  /**
   * Keeps track of documentation for CREATE TABLE statements so that we can re-use the doc string
   * when another table extends it with LIKE clause
   */
  private final Map<ObjectIdentifier, Optional<String>> createTableDocumentation = new HashMap<>();

  /**
   * We add a view on top of the created table with the name of the table. The reason we "cover"
   * CREATE TABLE statements with a view is because Flink expands references to physical tables by
   * adding computed columns and watermark, thus making it very difficult to reconcile the DAG
   * because of that repetition. By adding a view on top, we get a stable reference to the expanded
   * table that we can add to the tableLookup for resolution.
   *
   * <p>The view inherits the tags of the created table.
   *
   * @param addResult
   * @return
   */
  private TableAnalysis addSourceTable(AddTableResult addResult, ErrorCollector errors) {

    var view =
        createScanView(addResult.tableName + TEMP_VIEW_SUFFIX, addResult.baseTableIdentifier);
    // The query of the view is generated, so it is no query of the statement for the listener
    var statementListener = listener;
    listener = PlannerListener.NONE;
    ViewAnalysis viewAnalysis;
    try {
      viewAnalysis = analyzeView(view, false, addResult.hintsAndDoc, ErrorCollector.root());
    } finally {
      listener = statementListener;
    }
    SourceWatermarkValidator.validate(
        viewAnalysis.originalRelnode(), addResult.statementName, connectorName(addResult), errors);
    var tableBuilder = viewAnalysis.tableAnalysis();
    tableBuilder
        .objectIdentifier(addResult.baseTableIdentifier)
        .originalSql(addResult.completeCreateTableSql)
        // The view analysis documents the table from its doc string, without the column comments
        .documentation(addResult.documentation);

    // Remove trivial LogicalProject so that subsequent references match
    var relNode = tableBuilder.build().getOriginalRelnode();
    if (CalciteUtil.isTrivialProject(relNode)) {
      relNode = relNode.getInput(0);
    }

    var tableAnalysis =
        buildWithTags(
            tableBuilder.originalRelnode(relNode).collapsedRelnode(relNode), false, errors);

    tableLookup.registerTable(tableAnalysis);

    return tableAnalysis;
  }

  private static String connectorName(AddTableResult addResult) {
    return addResult
        .tableAnalysis
        .getSourceSinkTable()
        .flatMap(table -> table.connectorConfig().getConnectorName())
        .orElse("unknown");
  }

  /**
   * @param tableName the name of the table in Flink, which has a suffix for an export
   * @param statementName the name of the table in its {@code CREATE TABLE} statement
   * @param hintsAndDoc the hints and doc string of the statement, with the doc string of the table
   *     that its LIKE clause copies if it has none
   * @param documentation the documentation of the table: its doc string, with the comments of the
   *     columns that the doc string doesn't document
   * @param sourceView the view that covers the table for the queries that read it, see {@link
   *     #addSourceTable}; empty for a table that is only written
   */
  public record AddTableResult(
      String tableName,
      String statementName,
      ObjectIdentifier baseTableIdentifier,
      boolean isSourceTable,
      TableAnalysis tableAnalysis,
      SqlCreateTable createdTable,
      String completeCreateTableSql,
      HintsAndDoc hintsAndDoc,
      Documentation documentation,
      @With(AccessLevel.PRIVATE) Optional<TableAnalysis> sourceView) {}

  /**
   * Adds a table to Flink and analyzes the table for schema and primary key definition. If the
   * table does not have a connector, it is a mutation and we generate the connector via the
   * provided mutationBuilder.
   *
   * @param tableNameModifier
   * @param createTableSql
   * @param schemaLoader
   * @param mutationBuilder
   * @param hintsAndDoc the hints and doc string of the statement
   * @return
   */
  private AddTableResult addTable(
      Function<String, String> tableNameModifier,
      String createTableSql,
      SchemaLoader schemaLoader,
      Optional<MutationBuilder> mutationBuilder,
      HintsAndDoc hintsAndDoc,
      ErrorCollector errors) {

    var tableSqlNode = parseSQL(createTableSql);
    checkArgument(tableSqlNode instanceof SqlCreateTable, "Expected CREATE TABLE statement");
    var tableDefinition = FlinkSqlNodes.resolveTableProperties((SqlCreateTable) tableSqlNode);
    tableDefinition = FlinkSqlNodes.resolveRawJsonTypAliases(tableDefinition);
    var fullTable = tableDefinition;
    var origTableName = fullTable.getName().getSimple();
    final var finalTableName = tableNameModifier.apply(origTableName);
    var completeCreateTableSql = "";
    if (fullTable instanceof SqlCreateTableLike likeTable) {
      // Check if the LIKE clause is referencing an external schema
      var likeClause = likeTable.getTableLike();
      var likeTableName = likeClause.getSourceTable().toString();
      var likeTableProps = FlinkSqlNodes.resolveProperties(likeTable.getProperties());
      Optional<SchemaConversionResult> schema =
          schemaLoader.loadSchema(finalTableName, likeTableName, likeTableProps);
      if (schema.isPresent()) {
        // Use LIKE to merge schema with table definition
        var schemaTableName = finalTableName + SCHEMA_SUFFIX;
        // This should be a temporary table
        var connectorOptions = Map.of("connector", "datagen");
        if (!schema.get().connectorOptions().isEmpty()) {
          connectorOptions = schema.get().connectorOptions();
        }
        var schemaTable =
            FlinkSqlNodes.createTable(schemaTableName, schema.get().type(), connectorOptions, true);
        executeSqlNode(schemaTable);
        completeCreateTableSql += RelToFlinkSql.convertToString(schemaTable) + ";\n";

        likeClause =
            new SqlTableLike(
                likeClause.getParserPosition(),
                FlinkSqlNodes.identifier(schemaTableName),
                likeClause.getOptions());
      }

      fullTable = FlinkSqlNodes.createTableLike(finalTableName, tableDefinition, likeClause);

    } else if (!finalTableName.equals(tableDefinition.getName().getSimple())) {
      // Replace name but leave everything else
      fullTable = FlinkSqlNodes.createTable(finalTableName, tableDefinition);
    }
    MutationTableBuilder mutationBld = null;
    if (mutationBuilder.isPresent()) { // it's an internal CREATE TABLE for a mutation
      var tableBuilder = FlinkTableBuilder.toBuilder(fullTable);
      tableBuilder.setName(finalTableName);
      /* TODO: We want to create the table with a datagen connector so we can fully plan it
      and get the relnode for a tablescan. That allows us to pull out any computed columns (and the RexCalls)
      from the projection. This will also give us the relDataType which we currently set to null as
      we make some strong simplifying assumptions here.
      Note, that this requires we replace the table with the actual table (and the correct connector)
      in the schema with an ALTER TABLE statement.
       */
      mutationBld = mutationBuilder.get().createMutation(origTableName, tableBuilder, null);
      fullTable = tableBuilder.buildSql(false);
    }

    var tableOp = (CreateTableOperation) executeSqlNode(fullTable);
    validateMutationHints(tableOp, mutationBuilder);

    // Create table analysis
    var flinkSchema = tableOp.getCatalogTable().getResolvedSchema();
    var tableId = tableOp.getTableIdentifier();
    var tableHintsAndDoc = updateDocumentationFromLike(tableId, fullTable, hintsAndDoc);
    // The comment of a column that the doc string doesn't document is its documentation
    var columnComments = columnComments(flinkSchema);
    var documentation = tableHintsAndDoc.getDocumentation().withColumnDocsIfAbsent(columnComments);
    var tags = getDeclaredTags(origTableName, fullTable, columnComments, documentation, errors);
    // Map primary key
    var pk =
        flinkSchema
            .getPrimaryKey()
            .map(
                flinkPk ->
                    PrimaryKeyMap.of(
                        flinkPk.getColumns().stream()
                            .map(
                                name ->
                                    IntStream.range(0, flinkSchema.getColumns().size())
                                        .filter(
                                            i ->
                                                flinkSchema
                                                    .getColumns()
                                                    .get(i)
                                                    .getName()
                                                    .equalsIgnoreCase(name))
                                        .findFirst()
                                        .getAsInt())
                            .collect(Collectors.toList())))
            .orElse(PrimaryKeyMap.UNDEFINED);
    // Finish building mutation query by building input and output types from table schema
    if (mutationBld != null) {
      validateMutationPartitionKey(flinkSchema, mutationBld.build().getPartitionKey());
      var fields = convertSchema2RelDataType(flinkSchema);
      var inputType = CalciteUtil.getRelTypeBuilder(typeFactory);
      var outputType = CalciteUtil.getRelTypeBuilder(typeFactory);
      var computedColumns = mutationBld.build().getComputedColumns();
      for (var i = 0; i < flinkSchema.getColumns().size(); i++) {
        var field = fields.get(i);
        var column = flinkSchema.getColumns().get(i);
        outputType.add(field);
        // Check if field is a computed column, if so it should not be part of input type
        var computedColumn = computedColumns.get(column.getName());
        if (computedColumn != null) {
          // if computed column is UUID and we don't have a pk, select it as pk
          if (pk.isUndefined() && computedColumn.metadataType() == MetadataType.UUID) {
            pk = PrimaryKeyMap.of(List.of(i));
          }
        } else if (!(column instanceof ComputedColumn)) {
          inputType.add(field);
        }
      }
      mutationBld.inputDataType(inputType.build());
      mutationBld.outputDataType(outputType.build());
      mutationBld.tags(tags);
      mutationBld.documentation(documentation);
    }
    var connector =
        new FlinkConnectorConfigWrapper(
            tableOp.getCatalogTable().getOptions(),
            catalogManager.getCatalog(tableId.getCatalogName()));
    var tableAnalysis =
        TableAnalysis.makeRootSourceTable(
            tableId,
            new SourceSinkTableAnalysis(
                connector, flinkSchema, mutationBld != null ? mutationBld.build() : null),
            connector.getTableType(),
            pk,
            tags);
    tableLookup.registerTable(tableAnalysis);
    completeCreateTableSql += RelToFlinkSql.convertToString(fullTable);
    return new AddTableResult(
        finalTableName,
        origTableName,
        tableId,
        connector.isSourceConnector(),
        tableAnalysis,
        fullTable,
        completeCreateTableSql,
        tableHintsAndDoc,
        documentation,
        Optional.empty());
  }

  /**
   * The tags that a {@code CREATE TABLE} statement declares in its documentation, which includes
   * the comments of the columns that its doc string doesn't document, also of the columns that a
   * LIKE clause copies. All comments of the columns that the statement declares are validated,
   * since the comments that a LIKE clause copies are validated on the table that declares them.
   *
   * @param tableName the name of the table in its {@code CREATE TABLE} statement
   * @param columnComments the comments of all columns of the table, by column name
   * @param documentation the documentation of the table
   */
  private TableTags getDeclaredTags(
      String tableName,
      SqlCreateTable createdTable,
      Map<String, String> columnComments,
      Documentation documentation,
      ErrorCollector errors) {

    createdTable.getColumnList().stream()
        .map(column -> ((SqlTableColumn) column).getComment())
        .forEach(comment -> tagAnalyzer.validateTags(comment, errors));

    var declared = tagAnalyzer.declaredTags(documentation);
    tagAnalyzer.checkCommentTagsDeclared(tableName, columnComments, declared, errors);

    return declared;
  }

  /** The comments of the table's columns, by column name. */
  private static Map<String, String> columnComments(ResolvedSchema schema) {
    var comments = new LinkedHashMap<String, String>();
    schema
        .getColumns()
        .forEach(
            column ->
                column
                    .getComment()
                    .filter(comment -> !comment.isBlank())
                    .ifPresent(comment -> comments.put(column.getName(), comment)));
    return comments;
  }

  public ObjectIdentifier createSinkTable(FlinkTableBuilder tableBuilder) {
    return ((CreateTableOperation) executeSqlNode(tableBuilder.buildSql(false)))
        .getTableIdentifier();
  }

  /**
   * Creates a table that only queries outside of Flink read, without adding it to the Flink plan,
   * e.g. a table that the deployment of another project writes.
   */
  public ObjectIdentifier createTableOutsidePlan(FlinkTableBuilder tableBuilder) {
    return ((CreateTableOperation) execute(tableBuilder.buildSql(false), false))
        .getTableIdentifier();
  }

  /** Adds a generated materialization insert whose conflict behavior is resolved after planning. */
  public void addInsert(RelNode relNode, ObjectIdentifier sinkTableId, boolean isUpsertSink) {
    insertConflictPlanner.addInsert(
        RelToFlinkSql.convertToSqlNode(relNode), sinkTableId, isUpsertSink);
  }

  /** Adds a generated direct-export insert without automatic conflict resolution. */
  public void addDirectInsert(
      RelNode relNode, ObjectIdentifier sinkTableId, @Nullable Integer batchIdx) {
    var selectQuery = RelToFlinkSql.convertToSqlNode(relNode);
    planBuilder.addInsert(FlinkSqlNodes.createInsert(selectQuery, sinkTableId), batchIdx);
  }

  /** Adds a user-authored insert without changing its SQL or conflict behavior. */
  public void addRawInsert(RichSqlInsert insert, int batchIdx) {
    planBuilder.addInsert(insert, batchIdx);
  }

  /**
   * Whether Flink can plan an insert on its own, with the views as they are at the end of the
   * scripts, e.g. one that only the test runner reads, see {@link #addCheckedInsert}.
   */
  public boolean isPlannable(String insertSql) {
    viewPlans.restoreViews();
    try {
      tEnv.explainSql(insertSql);
      return true;
    } catch (RuntimeException e) {
      return false;
    }
  }

  /** Adds an insert that {@link #isPlannable} accepted to the last batch. */
  public void addCheckedInsert(String insertSql) {
    planBuilder.addInsert((RichSqlInsert) parseSQL(insertSql));
  }

  public void nextBatch() {
    planBuilder.nextBatch();
  }

  public int currentBatch() {
    return planBuilder.currentBatch();
  }

  public SqlOperator lookupUserDefinedFunction(FunctionDefinition fct) {
    var fnName = FunctionUtil.getFunctionName(fct.getClass()).getDisplay();
    List<SqlOperator> list = new ArrayList<>();
    var flinkPlanner = this.validatorSupplier.get();
    flinkPlanner
        .getOrCreateSqlValidator()
        .getOperatorTable()
        .lookupOperatorOverloads(
            new SqlIdentifier(fnName, SqlParserPos.ZERO),
            SqlFunctionCategory.USER_DEFINED_FUNCTION,
            SqlSyntax.FUNCTION,
            list,
            SqlNameMatchers.liberal());
    checkArgument(!list.isEmpty(), "Could not find function: " + fnName);
    return list.get(0);
  }

  public SqlNode addUserDefinedFunction(String name, String clazz, boolean isSystem) {
    var functionSql = FlinkSqlNodes.createFunction(name, clazz, isSystem);
    var addFctOp = executeSqlNode(functionSql);
    // Function definitions are not in the compiled plan, have to add them explicitly but with fully
    // resolved identifier
    if (addFctOp instanceof CreateCatalogFunctionOperation operation) {
      functionSql =
          FlinkSqlNodes.createFunction(
              FlinkSqlNodes.identifier(operation.getFunctionIdentifier()), clazz, isSystem);
    }
    planBuilder.addFullyResolvedFunction(RelToFlinkSql.convertToString(functionSql));
    return functionSql;
  }

  private static void checkResultOk(TableResultInternal result) {
    checkArgument(result == TableResultInternal.TABLE_RESULT_OK, "Result is not OK: %s", result);
  }

  private List<RelDataTypeField> convertSchema2RelDataType(ResolvedSchema schema) {
    return parseSchema(schema, false).stream().map(ParsedRelDataTypeResult::field).toList();
  }

  List<ParsedRelDataTypeResult> parseSchema(ResolvedSchema schema, boolean createFunctions) {
    var fields = new ArrayList<ParsedRelDataTypeResult>();

    var typeBuilder = CalciteUtil.getRelTypeBuilder(typeFactory);
    RelDataType physicalType = null;
    for (var i = 0; i < schema.getColumns().size(); i++) {
      var column = schema.getColumns().get(i);

      checkArgument(
          physicalType == null || column instanceof ComputedColumn,
          "Physical column %s occurs after computed column. Computed columns must be last",
          column.getName());

      DataType type = null;
      var metadata = Optional.<String>empty();
      var function = Optional.<FlinkExecFunction>empty();

      if (column instanceof PhysicalColumn physicalColumn) {
        type = physicalColumn.getDataType();

      } else if (column instanceof MetadataColumn metadataColumn) {
        type = metadataColumn.getDataType();
        metadata = metadataColumn.getMetadataKey();

      } else if (column instanceof ComputedColumn computedColumn) {
        if (physicalType == null) {
          physicalType = typeBuilder.build();
        }
        type = computedColumn.getDataType();
        var rexExp = (RexNodeExpression) computedColumn.getExpression();

        if (createFunctions) {
          var listOutput = rexExp.getOutputDataType() instanceof CollectionDataType;
          function =
              Optional.of(
                  execFnFactory.create(
                      rexExp.getRexNode(), rexExp.asSummaryString(), physicalType, listOutput));
        }
      }

      if (type == null) {
        throw new StatementParserException(
            ErrorLabel.GENERIC, new FileLocation(i, 1), "Invalid type: " + column);
      }

      var field =
          new RelDataTypeFieldImpl(
              column.getName(),
              i,
              typeFactory.createFieldTypeFromLogicalType(type.getLogicalType()));
      fields.add(new ParsedRelDataTypeResult(field, metadata, function));

      if (physicalType == null) {
        typeBuilder.add(field);
      }
    }

    return fields;
  }

  @SneakyThrows
  public Operation executeSQL(String sqlStatement) {
    return executeSqlNode(parseSQL(sqlStatement));
  }

  public Operation executeSqlNode(SqlNode sqlNode) {
    return execute(sqlNode, true);
  }

  private Operation execute(SqlNode sqlNode, boolean addToPlan) {
    forgetShadowedView(sqlNode);
    if (addToPlan) {
      planBuilder.add(sqlNode);
    }
    var operation = getOperation(sqlNode);
    checkResultOk(tEnv.executeInternal(operation));
    return operation;
  }

  /**
   * Makes queries expand a view again before a statement that Flink refuses while a temporary view
   * shadows the view: one that alters the view, or that creates a temporary view or table of its
   * name, since there can only be one temporary object of a name.
   */
  private void forgetShadowedView(SqlNode sqlNode) {
    if (sqlNode instanceof SqlAlterViewAs alterView) {
      viewPlans.forget(
          catalogManager.qualifyIdentifier(UnresolvedIdentifier.of(alterView.getFullName())));
    } else if (sqlNode instanceof SqlCreateView view && view.isTemporary()) {
      viewPlans.forget(qualifyIdentifier(view.getName()));
    } else if (sqlNode instanceof SqlCreateTable table && table.isTemporary()) {
      viewPlans.forget(qualifyIdentifier(table.getName()));
    }
  }

  Operation getOperation(SqlNode sqlNode) {
    return SqlNodeToOperationConversion.convert(validatorSupplier.get(), catalogManager, sqlNode)
        .orElseThrow(() -> new TableException("Unsupported query: " + sqlNode));
  }

  private static List<URL> getUdfUrls(WorkspacePaths workspacePaths) {
    List<URL> urls = new ArrayList<>();
    try (var stream = Files.newDirectoryStream(workspacePaths.getUdfPath(), "*.jar")) {
      stream.forEach(
          p -> {
            try {
              urls.add(p.toUri().toURL());
            } catch (MalformedURLException e) {
              throw new RuntimeException(e);
            }
          });
    } catch (IOException e) {
      // Means there is no lib directory
    }
    return urls;
  }

  private static void validateMutationHints(
      CreateTableOperation tableOp, Optional<MutationBuilder> mutationBuilder) {
    var tableName = tableOp.getTableIdentifier().getObjectName();
    var options = tableOp.getCatalogTable().getOptions();

    // TODO: Collect supported engines dynamically in a sane way
    if (!tableName.endsWith("_schema") && options.isEmpty() && mutationBuilder.isEmpty()) {
      throw new NoLocationStatementParserException(
          "Mutation engine hint \"/*+ engine(...) */\" is required for internal CREATE TABLE statements."
              + " Supported engines: \"kafka\", \"iceberg\".");
    }
  }

  /**
   * Partition columns must be physical, which includes the 'uuid' and 'auth' metadata columns the
   * server fills in. Flink does not check this for engines that remove the partition from the
   * table, e.g. Kafka uses it as the message key, which the server builds before the record is
   * written.
   */
  private static void validateMutationPartitionKey(
      ResolvedSchema schema, List<String> partitionKey) {

    for (var colName : partitionKey) {
      if (!schema.getColumn(colName).map(Column::isPhysical).orElse(false)) {
        var availableCols =
            schema.getColumns().stream()
                .filter(Column::isPhysical)
                .map(Column::getName)
                .collect(Collectors.joining(", "));

        throw new NoLocationStatementParserException(
            "Invalid PARTITIONED BY column [%s]: partition columns must be regular columns or 'uuid' or 'auth' metadata columns. Available columns: [%s]"
                .formatted(colName, availableCols));
      }
    }
  }
}
