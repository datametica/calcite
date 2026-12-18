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
package org.apache.calcite.rel.rel2sql;

import org.apache.calcite.plan.PivotRelTrait;
import org.apache.calcite.plan.PivotRelTraitDef;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelTrait;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.SubQueryAliasTrait;
import org.apache.calcite.plan.SubQueryAliasTraitDef;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlPivot;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.fun.SqlCase;
import org.apache.calcite.sql.fun.SqlCountAggFunction;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.util.Litmus;
import org.apache.calcite.util.Util;

import org.checkerframework.checker.nullness.qual.Nullable;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Class to identify Rel structure which is of UNPIVOT Type.
 */

public class PivotRelToSqlUtil {
  private static final String PIVOT_KEY = "pivot_key";
  private static final String KEY_SEPARATOR = "|";
  private static final String PIVOT_AXIS = "pivot_axis_";
  SqlParserPos pos;
  String pivotTableAlias = "";

  PivotRelToSqlUtil(SqlParserPos pos) {
    this.pos = pos;
  }

  /**
   * Builds SqlPivotNode for Aggregate RelNode.
   *
   * @param e                The aggregate node with pivot relTrait flag
   * @param builder          The SQL builder
   * @param selectColumnList selectNodeList from Project node
   * @return Result with sqlPivotNode wrap in it.
   */
  public SqlNode buildSqlPivotNode(
      Aggregate e, SqlImplementor.Builder builder, List<SqlNode> selectColumnList,
      List<SqlNode> aggregateInClauseFieldList) {
    //create query parameter
    Optional<RelTrait> pivotRelTrait =
        Optional.ofNullable(e.getTraitSet().getTrait(PivotRelTraitDef.instance));
    boolean hasSubquery = false;
    if (pivotRelTrait.isPresent()) {
      hasSubquery = ((PivotRelTrait) pivotRelTrait.get()).hasSubquery();
      pivotTableAlias = ((PivotRelTrait) pivotRelTrait.get()).getPivotAlias();
    }
    SqlNode query;
    if (hasSubquery) {
      query = builder.select;
    } else {
      query = builder.select.getFrom();
    }

    //create axisList parameter
    SqlNodeList axisNodeList = getAxisNodeList(selectColumnList, hasSubquery, e);
    boolean[] hasQualifiedAxis = {false};
    String subQueryAlias = getSubQueryAlias(e.getInput().getTraitSet());
    axisNodeList.accept(new SqlShuttle() {
      @Override public SqlNode visit(SqlIdentifier alias) {
        if (alias.names.size() > 1 && subQueryAlias.equalsIgnoreCase(alias.names.get(0))) {
          hasQualifiedAxis[0] = true;
        }
        return alias;
      }
    });
    if (hasQualifiedAxis[0]) {
      query = SqlStdOperatorTable.AS.createCall(pos, query, new SqlIdentifier(subQueryAlias, pos));
    }

    //create pivotAggregateColumnList parameter
    SqlNodeList pivotAggregateColumnList = getAggregateColumnNode(e);

    //create inValues List parameter
    SqlNodeList pivotInClauseValueNodes =
        getPivotInClauseValueNodes(selectColumnList, aggregateInClauseFieldList);

    //create Pivot Node
    return wrapSqlPivotInSqlSelectSqlNode(
        builder, query, pivotAggregateColumnList, axisNodeList, pivotInClauseValueNodes);
  }

  /**
   * Returns whether every pivot filter of the aggregate compares several axis
   * columns, as {@code FOR (a, b) IN ((1, 2) AS x)} does.
   */
  public static boolean isMultiColumnPivot(Aggregate e) {
    return !multiColumnConditions(e).isEmpty();
  }

  private static Map<Integer, List<RexNode>> multiColumnConditions(Aggregate e) {
    Map<Integer, List<RexNode>> conditions = new LinkedHashMap<>();
    if (!(e.getInput() instanceof Project)) {
      return conditions;
    }
    List<RexNode> projects = ((Project) e.getInput()).getProjects();
    for (AggregateCall aggCall : e.getAggCallList()) {
      if (aggCall.filterArg < 0) {
        return new LinkedHashMap<>();
      }
      RexNode condition = projects.get(aggCall.filterArg);
      if (condition.getKind() == SqlKind.IS_TRUE) {
        condition = ((RexCall) condition).getOperands().get(0);
      }
      List<RexNode> equalities = RelOptUtil.conjunctions(condition);
      if (condition.getKind() != SqlKind.AND || equalities.size() < 2
          || !equalities.stream().allMatch(it -> it.getKind() == SqlKind.EQUALS)) {
        return new LinkedHashMap<>();
      }
      conditions.put(aggCall.filterArg, equalities);
    }
    return conditions;
  }

  /**
   * Builds the PIVOT for an aggregate with several axis columns. A dialect
   * without multi-column PIVOT gets one key column, {@code CONCAT(a, '|', b)},
   * in the pivot source, and joined IN values, {@code '1|2' AS x}.
   */
  public SqlNode buildMultiColumnSqlPivotNode(Aggregate e,
      SqlImplementor.Builder builder) {
    Optional<RelTrait> pivotRelTrait =
        Optional.ofNullable(e.getTraitSet().getTrait(PivotRelTraitDef.instance));
    boolean hasSubquery =
        pivotRelTrait.map(it -> ((PivotRelTrait) it).hasSubquery()).orElse(false);
    pivotRelTrait.ifPresent(trait -> pivotTableAlias = ((PivotRelTrait) trait).getPivotAlias());
    Map<Integer, List<RexNode>> conditions = multiColumnConditions(e);
    int firstFilter = conditions.keySet().iterator().next();
    List<RexNode> firstEqualities = Objects.requireNonNull(conditions.get(firstFilter));
    Project project = (Project) e.getInput();
    SqlNodeList orderList = builder.select.getOrderList();

    SqlSelect source;
    List<@Nullable SqlNode> sourceItems = new ArrayList<>();
    List<SqlNode> axes = new ArrayList<>();
    if (hasSubquery) {
      source = builder.select;
      sourceItems.addAll(source.getSelectList());
      axes.addAll(axisNodes(source.getSelectList().get(firstFilter)));
    } else {
      List<String> inputNames = project.getInput().getRowType().getFieldNames();
      for (int i = 0; i < project.getProjects().size(); i++) {
        RexNode node = stripAs(project.getProjects().get(i));
        sourceItems.add(conditions.containsKey(i) ? null : inputIdentifier(node, inputNames));
      }
      for (RexNode equality : firstEqualities) {
        axes.add(inputIdentifier(stripAs(((RexCall) equality).getOperands().get(0)), inputNames));
      }
      source =
          new SqlSelect(pos, null, SqlNodeList.EMPTY, builder.select.getFrom(),
              null, null, null, null, null, null, null, SqlNodeList.EMPTY);
    }
    RelDataTypeFactory typeFactory = e.getCluster().getTypeFactory();
    List<RelDataType> axisTypes = new ArrayList<>();
    for (RexNode equality : firstEqualities) {
      axisTypes.add(((RexCall) equality).getOperands().get(0).getType());
    }

    Set<Integer> aggArgs = new HashSet<>();
    e.getAggCallList().forEach(aggCall -> aggArgs.addAll(aggCall.getArgList()));
    List<SqlNode> items = new ArrayList<>();
    List<Integer> axisPositions = new ArrayList<>();
    int keyPosition = -1;
    List<Boolean> remaining = new ArrayList<>();
    for (int i = 0; i < sourceItems.size(); i++) {
      SqlNode item = sourceItems.get(i);
      if (item == null || conditions.containsKey(i)) {
        continue;
      }
      int axis = axisOf(item, axes);
      if (axis >= 0) {
        axisPositions.add(items.size());
        keyPosition = keyPosition < 0 ? items.size() : keyPosition;
      }
      remaining.add(axis < 0 && !aggArgs.contains(i));
      items.add(item);
    }
    List<SqlNode> axisNames = new ArrayList<>();
    for (int i = 0; i < axes.size(); i++) {
      int position = indexOfAxis(items, axes.get(i));
      if (position < 0) {
        SqlNode axis = axes.get(i);
        items.add(axis instanceof SqlIdentifier ? axis
            : SqlStdOperatorTable.AS.createCall(pos, axis, new SqlIdentifier(PIVOT_AXIS + i, pos)));
        position = items.size() - 1;
        axisPositions.add(position);
        remaining.add(false);
      }
      axisNames.add(itemIdentifier(items.get(position)));
    }
    if (keyPosition < 0) {
      keyPosition = remaining.lastIndexOf(true) + 1;
    }
    String keyName = uniqueKeyName(items);

    boolean multiColumn = builder.context.dialect.supportsMultiColumnPivot();
    SqlNode query;
    if (multiColumn) {
      source.setSelectList(new SqlNodeList(items, pos));
      query = source;
    } else {
      boolean wrap = !isPlainProjection(source);
      SqlNode pivotKey =
          pivotKeyItem(wrap ? axisNames : axes, axisTypes, keyName, builder, typeFactory);
      List<SqlNode> pivotSourceItems = new ArrayList<>();
      for (int i = 0; i < items.size(); i++) {
        if (i == keyPosition) {
          pivotSourceItems.add(pivotKey);
        }
        if (!axisPositions.contains(i)) {
          pivotSourceItems.add(wrap ? itemIdentifier(items.get(i)) : items.get(i));
        }
      }
      if (keyPosition == items.size()) {
        pivotSourceItems.add(pivotKey);
      }
      if (wrap) {
        source.setSelectList(new SqlNodeList(items, pos));
        query =
            new SqlSelect(pos, null, new SqlNodeList(pivotSourceItems, pos), source,
                null, null, null, null, null, null, null, SqlNodeList.EMPTY);
      } else {
        source.setSelectList(new SqlNodeList(pivotSourceItems, pos));
        query = source;
      }
    }

    SqlNodeList axisNodeList = new SqlNodeList(pos);
    if (multiColumn) {
      axisNames.forEach(axisNodeList::add);
    } else {
      axisNodeList.add(new SqlIdentifier(keyName, pos));
    }

    List<@Nullable String> valueAliases = new ArrayList<>();
    SqlNodeList inValues = new SqlNodeList(pos);
    for (List<RexNode> equalities : distinctConditions(conditions).values()) {
      String alias = null;
      List<SqlNode> values = new ArrayList<>();
      List<SqlNode> keyParts = new ArrayList<>();
      List<String> valueStrings = new ArrayList<>();
      boolean hasNull = false;
      for (RexNode equality : equalities) {
        RexNode value = ((RexCall) equality).getOperands().get(1);
        if (value.getKind() == SqlKind.AS) {
          alias = RexLiteral.stringValue(((RexCall) value).getOperands().get(1));
          value = ((RexCall) value).getOperands().get(0);
        }
        SqlNode valueNode = builder.context.toSql(null, value);
        values.add(valueNode);
        hasNull = hasNull || isNullLiteral(value);
        String folded = foldedValue(value);
        if (folded != null) {
          valueStrings.add(folded);
        }
        if (!keyParts.isEmpty()) {
          keyParts.add(SqlLiteral.createCharString(KEY_SEPARATOR, pos));
        }
        keyParts.add(folded != null ? SqlLiteral.createCharString(folded, pos)
            : castToString(valueNode, builder, typeFactory));
      }
      SqlNode inValue;
      if (multiColumn) {
        inValue = new SqlNodeList(values, pos);
      } else if (hasNull) {
        // A tuple with NULL never matches a row. A non-null key always holds a
        // separator, so the empty string never matches either.
        inValue = SqlLiteral.createCharString("", pos);
      } else if (valueStrings.size() == equalities.size()) {
        inValue = SqlLiteral.createCharString(String.join(KEY_SEPARATOR, valueStrings), pos);
      } else {
        // A date or an expression value is cast to text the same way as its
        // FOR column in the key.
        inValue = SqlLibraryOperators.CONCAT_FUNCTION.createCall(pos, keyParts);
      }
      valueAliases.add(alias);
      inValues.add(alias == null ? inValue
          : SqlStdOperatorTable.AS.createCall(pos, inValue, new SqlIdentifier(alias, pos)));
    }

    List<@Nullable String> aggAliases = new ArrayList<>();
    List<SqlNode> aggNodes = new ArrayList<>();
    SqlNodeList aggList = new SqlNodeList(pos);
    String firstValueAlias = valueAliases.get(0);
    List<String> projectNames = project.getRowType().getFieldNames();
    for (AggregateCall aggCall : e.getAggCallList()) {
      if (aggCall.filterArg != firstFilter) {
        continue;
      }
      String aggAlias = firstValueAlias != null && aggCall.name != null
          && aggCall.name.length() > firstValueAlias.length() + 1
          && aggCall.name.startsWith(firstValueAlias + "_")
          ? aggCall.name.substring(firstValueAlias.length() + 1) : null;
      SqlNode argument;
      if (aggCall.getArgList().isEmpty()) {
        argument = SqlIdentifier.STAR;
      } else {
        int arg = aggCall.getArgList().get(0);
        SqlNode argItem = sourceItems.get(arg);
        argument = argItem == null
            ? new SqlIdentifier(projectNames.get(arg), pos) : itemIdentifier(argItem);
      }
      aggAliases.add(aggAlias);
      aggNodes.add(aggCall.getAggregation().createCall(pos, argument));
    }
    boolean someAliased = aggAliases.stream().anyMatch(Objects::nonNull);
    List<@Nullable String> pivotAggAliases = new ArrayList<>();
    for (int i = 0; i < aggNodes.size(); i++) {
      // BigQuery needs an alias on every aggregate once one of them has one.
      String aggAlias = aggAliases.get(i) == null && someAliased
          ? uniqueAggAlias(aggAliases, i) : aggAliases.get(i);
      pivotAggAliases.add(aggAlias);
      aggList.add(aggAlias == null ? aggNodes.get(i)
          : SqlStdOperatorTable.AS.createCall(pos, aggNodes.get(i),
              new SqlIdentifier(aggAlias, pos)));
    }

    SqlNodeList selectList = SqlNodeList.EMPTY;
    if (!multiColumn && someAliased) {
      selectList = new SqlNodeList(pos);
      for (int i = 0; i < remaining.size(); i++) {
        if (remaining.get(i)) {
          selectList.add(itemIdentifier(items.get(i)));
        }
      }
      for (String valueAlias : valueAliases) {
        for (int i = 0; i < aggAliases.size(); i++) {
          String sourceAlias = aggAliases.get(i);
          selectList.add(
              SqlStdOperatorTable.AS.createCall(pos,
                  new SqlIdentifier(pivotAggAliases.get(i) + "_" + valueAlias, pos),
                  new SqlIdentifier(
                      sourceAlias == null ? valueAlias : valueAlias + "_" + sourceAlias, pos)));
        }
      }
    }
    SqlPivot sqlPivot = new SqlPivot(pos, query, aggList, axisNodeList, inValues);
    SqlNode from = sqlPivot;
    if (pivotTableAlias != null && builder.context.dialect.supportsPivotTableAlias()) {
      from =
          SqlStdOperatorTable.AS.createCall(pos, sqlPivot, new SqlIdentifier(pivotTableAlias, pos));
    }
    return new SqlSelect(SqlParserPos.ZERO, null, selectList, from,
        null, null, null, null, orderList, null, null, SqlNodeList.EMPTY);
  }

  private SqlIdentifier inputIdentifier(RexNode node, List<String> inputNames) {
    if (!(node instanceof RexInputRef)) {
      throw new IllegalStateException("PIVOT column " + node + " is not an input column");
    }
    return new SqlIdentifier(inputNames.get(((RexInputRef) node).getIndex()), pos);
  }

  private static RexNode stripAs(RexNode node) {
    return node.getKind() == SqlKind.AS ? ((RexCall) node).getOperands().get(0) : node;
  }

  private static int axisOf(SqlNode item, List<SqlNode> axes) {
    for (int i = 0; i < axes.size(); i++) {
      if (sameColumn(item, axes.get(i))) {
        return i;
      }
    }
    return -1;
  }

  private static int indexOfAxis(List<SqlNode> items, SqlNode axis) {
    for (int i = 0; i < items.size(); i++) {
      if (sameColumn(items.get(i), axis)) {
        return i;
      }
    }
    return -1;
  }

  private static boolean sameColumn(SqlNode item, SqlNode axis) {
    SqlNode expression = SqlUtil.stripAs(item);
    if (expression.equalsDeep(axis, Litmus.IGNORE)) {
      return true;
    }
    if (axis instanceof SqlIdentifier && ((SqlIdentifier) axis).isSimple()) {
      String itemName = item.getKind() == SqlKind.AS
          ? ((SqlBasicCall) item).operand(1).toString()
          : expression instanceof SqlIdentifier
              ? Util.last(((SqlIdentifier) expression).names) : null;
      return ((SqlIdentifier) axis).getSimple().equalsIgnoreCase(itemName);
    }
    return false;
  }

  /** The axis columns of a pivot filter item, {@code (a = 1 AND b = 2) IS TRUE AS $f3}. */
  private static List<SqlNode> axisNodes(SqlNode filterItem) {
    SqlNode condition = SqlUtil.stripAs(filterItem);
    if (condition.getKind() == SqlKind.IS_TRUE) {
      condition = ((SqlBasicCall) condition).operand(0);
    }
    List<SqlNode> axes = new ArrayList<>();
    collectAxes(condition, axes);
    return axes;
  }

  private static void collectAxes(SqlNode condition, List<SqlNode> axes) {
    SqlBasicCall call = (SqlBasicCall) condition;
    if (call.getKind() == SqlKind.AND) {
      call.getOperandList().forEach(operand -> collectAxes(operand, axes));
    } else {
      axes.add(SqlUtil.stripAs(call.operand(0)));
    }
  }

  private SqlNode pivotKeyItem(List<SqlNode> axes, List<RelDataType> axisTypes, String keyName,
      SqlImplementor.Builder builder, RelDataTypeFactory typeFactory) {
    List<SqlNode> operands = new ArrayList<>();
    for (int i = 0; i < axes.size(); i++) {
      if (i > 0) {
        operands.add(SqlLiteral.createCharString(KEY_SEPARATOR, pos));
      }
      SqlNode axis = axes.get(i);
      if (!SqlTypeUtil.inCharFamily(axisTypes.get(i))) {
        axis = castToString(axis, builder, typeFactory);
      }
      operands.add(axis);
    }
    return SqlStdOperatorTable.AS.createCall(pos,
        SqlLibraryOperators.CONCAT_FUNCTION.createCall(pos, operands),
        new SqlIdentifier(keyName, pos));
  }

  private SqlNode castToString(SqlNode node, SqlImplementor.Builder builder,
      RelDataTypeFactory typeFactory) {
    SqlNode castSpec =
        Objects.requireNonNull(
            builder.context.dialect.getCastSpec(typeFactory.createSqlType(SqlTypeName.VARCHAR)));
    return SqlStdOperatorTable.CAST.createCall(pos, node, castSpec);
  }

  /** {@code pivot_key}, or {@code pivot_key_1}, ... when the source already has that column. */
  private String uniqueKeyName(List<SqlNode> items) {
    Set<String> names = new HashSet<>();
    for (SqlNode item : items) {
      SqlNode name = itemIdentifier(item);
      if (name instanceof SqlIdentifier) {
        names.add(((SqlIdentifier) name).getSimple().toUpperCase(Locale.ROOT));
      }
    }
    String keyName = PIVOT_KEY;
    for (int i = 1; names.contains(keyName.toUpperCase(Locale.ROOT)); i++) {
      keyName = PIVOT_KEY + "_" + i;
    }
    return keyName;
  }

  private static String uniqueAggAlias(List<@Nullable String> aggAliases, int index) {
    String alias = "agg_" + (index + 1);
    while (aggAliases.contains(alias)) {
      alias = alias + "_";
    }
    return alias;
  }

  private static Map<Integer, List<RexNode>> distinctConditions(
      Map<Integer, List<RexNode>> conditions) {
    Map<Integer, List<RexNode>> distinct = new LinkedHashMap<>();
    Set<String> seen = new HashSet<>();
    conditions.forEach((index, equalities) -> {
      if (seen.add(equalities.toString())) {
        distinct.put(index, equalities);
      }
    });
    return distinct;
  }

  private SqlNode itemIdentifier(SqlNode item) {
    if (item.getKind() == SqlKind.AS) {
      return ((SqlBasicCall) item).operand(1);
    }
    if (item instanceof SqlIdentifier) {
      return new SqlIdentifier(Util.last(((SqlIdentifier) item).names), pos);
    }
    return new SqlIdentifier(String.valueOf(SqlValidatorUtil.alias(item)), pos);
  }

  private static boolean isPlainProjection(SqlSelect select) {
    if (select.getGroup() != null || select.getHaving() != null || select.isDistinct()
        || !select.getWindowList().isEmpty() || select.getFetch() != null
        || select.getOffset() != null) {
      return false;
    }
    boolean[] hasOver = {false};
    select.getSelectList().accept(new SqlShuttle() {
      @Override public @Nullable SqlNode visit(SqlCall call) {
        if (call.getKind() == SqlKind.OVER) {
          hasOver[0] = true;
          return call;
        }
        return super.visit(call);
      }
    });
    return !hasOver[0];
  }

  private static boolean isNullLiteral(RexNode value) {
    RexNode literal =
        value.getKind() == SqlKind.CAST ? ((RexCall) value).getOperands().get(0) : value;
    return literal instanceof RexLiteral && ((RexLiteral) literal).isNull();
  }

  /** The text of a character or exact numeric literal, as CAST(... AS STRING)
   * prints it; null for any other value. */
  private static @Nullable String foldedValue(RexNode value) {
    RexNode literal =
        value.getKind() == SqlKind.CAST ? ((RexCall) value).getOperands().get(0) : value;
    if (!(literal instanceof RexLiteral) || ((RexLiteral) literal).isNull()) {
      return null;
    }
    RexLiteral rexLiteral = (RexLiteral) literal;
    if (SqlTypeUtil.inCharFamily(value.getType())
        && SqlTypeUtil.inCharFamily(rexLiteral.getType())) {
      return rexLiteral.getValueAs(String.class);
    }
    if (SqlTypeUtil.isExactNumeric(value.getType())
        && rexLiteral.getValue() instanceof BigDecimal) {
      return ((BigDecimal) rexLiteral.getValue()).stripTrailingZeros().toPlainString();
    }
    return null;
  }

  private SqlNode wrapSqlPivotInSqlSelectSqlNode(
      SqlImplementor.Builder builder, SqlNode query, SqlNodeList pivotAggregateColumnList,
      SqlNodeList axisNodeList, SqlNodeList pivotInClauseValueNodes) {
    SqlPivot sqlPivot =
        new SqlPivot(pos, query, pivotAggregateColumnList, axisNodeList, pivotInClauseValueNodes);
    SqlNode sqlTableAlias = sqlPivot;
    if (pivotTableAlias != null && builder.context.dialect.supportsPivotTableAlias()) {
      sqlTableAlias =
          SqlStdOperatorTable.AS.createCall(pos, sqlPivot,
              new SqlIdentifier(pivotTableAlias, pos));
    }
    SqlNode select =
        new SqlSelect(SqlParserPos.ZERO, null, SqlNodeList.EMPTY, sqlTableAlias,
            null, null, null, null, builder.select.getOrderList(),
            null, null, SqlNodeList.EMPTY);
    return select;
  }

  private SqlNodeList getPivotInClauseValueNodes(List<SqlNode> selectNodeList,
      List<SqlNode> aggregateInClauseFieldList) {
    SqlNodeList inColumnList = new SqlNodeList(pos);

    if (aggregateInClauseFieldList.isEmpty()) {
      selectNodeList.stream()
          .filter(x -> !(x instanceof SqlIdentifier))
          .map(node -> {
            // Extract the specific node as per your expression
            SqlBasicCall sqlBasicCall = (SqlBasicCall) ((SqlBasicCall) node).getOperandList().get(0);
            if (sqlBasicCall.getOperator().kind == SqlKind.IS_TRUE) {
              sqlBasicCall = sqlBasicCall.operand(0);
            }
            SqlNode secondOperand = extractSecondOperand(sqlBasicCall);

            if (secondOperand instanceof SqlBasicCall && secondOperand.getKind() == SqlKind.AS
                && ((SqlBasicCall) secondOperand).operand(1) instanceof SqlCharStringLiteral) {
              return modifyAlias(secondOperand);
            }

            return secondOperand;
          })
          .filter(Objects::nonNull)
          .forEach(inColumnList::add);
    }

    inColumnList.addAll(modifyInClauseAliases(aggregateInClauseFieldList));

    return inColumnList;
  }

  private List<SqlNode> modifyInClauseAliases(List<SqlNode> aggregateInClauseFieldList) {
    return aggregateInClauseFieldList.stream().map(this::modifyAlias).collect(Collectors.toList());
  }

  private SqlNode modifyAlias(SqlNode sqlNode) {
    if (sqlNode instanceof SqlBasicCall) {
      SqlBasicCall sqlBasicCall = (SqlBasicCall) sqlNode;
      if (sqlBasicCall.getOperator() == SqlStdOperatorTable.AS
          && (sqlBasicCall.operand(1) instanceof SqlCharStringLiteral)) {
        String alias = ((SqlCharStringLiteral) sqlBasicCall.operand(1)).toValue();
        assert alias != null;
        return SqlStdOperatorTable.AS.createCall(pos, sqlBasicCall.operand(0),
            new SqlIdentifier(alias, pos));
      }
    }
    return sqlNode;
  }

  private SqlNodeList getAggregateColumnNode(Aggregate e) {
    Set<SqlNode> aggArgList = new HashSet<>();
    Set<String> columnName = new HashSet<>();
    for (int i = 0; i < e.getAggCallList().size(); i++) {
      if (e.getAggCallList().get(i).getAggregation() instanceof SqlCountAggFunction
          && e.getAggCallList().get(i).getArgList().isEmpty()) {
        // If there is no parameter in "count" function, add a star
        // to it.
        columnName.add("*");
      } else {
        columnName.add(e.getInput().getRowType().getFieldList()
            .get(e.getAggCallList().get(i).getArgList().get(0)).getKey());
      }
    }
    String column = new ArrayList<>(columnName).get(0);
    SqlNode tempNode = column.equals("*") ? SqlIdentifier.STAR
        : new SqlIdentifier(new ArrayList<>(columnName).get(0), pos);
    SqlNode aggFunctionNode =
        e.getAggCallList().get(0).getAggregation().createCall(pos, tempNode);
    aggArgList.add(aggFunctionNode);
    return new SqlNodeList(aggArgList, pos);
  }

  private SqlNodeList getAxisNodeList(List<SqlNode> selectColumnList, boolean hasSubquery, Aggregate e) {

    final Set<SqlNode> modifiedAxisNodeList = new HashSet<>();

    SqlBasicCall pivotColumnAggregation =
        (SqlBasicCall) selectColumnList.get(selectColumnList.size() - 1);

    if (!hasSubquery) {
      SqlCase pivotColumnAggregationCaseCall =
          (SqlCase) (
              (SqlBasicCall) ((SqlBasicCall) selectColumnList
                  .get(selectColumnList.size() - 1))
                  .getOperandList().get(0)).getOperandList().get(0);
      SqlBasicCall caseConditionCall =
          (SqlBasicCall) pivotColumnAggregationCaseCall.getWhenOperands().get(0);
      SqlNode aggregateCol = caseConditionCall.operand(0) instanceof SqlBasicCall
          ? ((SqlBasicCall) caseConditionCall.operand(0)).operand(0)
          : caseConditionCall.operand(0);
      modifiedAxisNodeList.add(aggregateCol);
      return new SqlNodeList(modifiedAxisNodeList, pos);
    }

    SqlBasicCall sqlBasicCall = (SqlBasicCall) pivotColumnAggregation.getOperandList().get(0);
    if (sqlBasicCall.getOperator().kind == SqlKind.IS_TRUE) {
      sqlBasicCall = sqlBasicCall.operand(0);
    }
    SqlNode axisSqlNodeList = sqlBasicCall.operand(0);

    if (axisSqlNodeList instanceof SqlIdentifier) {
      modifiedAxisNodeList.add(axisSqlNodeList);
      return new SqlNodeList(modifiedAxisNodeList, pos);
    }
    assert axisSqlNodeList instanceof SqlBasicCall;
    SqlBasicCall axisNodeList = (SqlBasicCall) axisSqlNodeList;

    if (axisNodeList.getOperator().kind == SqlKind.AS) {
      if (isLowerFunction(axisNodeList.operand(0))) {
        addAxisNodeOperand(modifiedAxisNodeList, axisNodeList.operand(0), e);
      } else if (axisNodeList.operand(1) instanceof SqlCharStringLiteral) {
        modifiedAxisNodeList.add(getSqlIdentifier(axisNodeList.operand(1)));
      } else {
        modifiedAxisNodeList.add(axisNodeList);
      }
    } else {
      modifiedAxisNodeList.add(new SqlIdentifier(axisNodeList.toString(), SqlParserPos.QUOTED_ZERO));
    }
    return new SqlNodeList(modifiedAxisNodeList, pos);
  }

  private SqlIdentifier getSqlIdentifier(SqlCharStringLiteral alias) {
    return new SqlIdentifier(Objects.requireNonNull(alias.toValue()), SqlParserPos.QUOTED_ZERO);
  }

  private boolean isLowerFunction(SqlNode node) {
    return node instanceof SqlBasicCall
        && ((SqlBasicCall) node).getOperator() == SqlStdOperatorTable.LOWER;
  }

  private String getSubQueryAlias(RelTraitSet relTraitSet) {
    SubQueryAliasTrait relTrait = relTraitSet.getTrait(SubQueryAliasTraitDef.instance);
    if (relTrait  != null) {
      return relTrait.getSubQueryAlias();
    }
    return null;
  }

  private boolean hasSameAliasNotInAxisColumn(SqlBasicCall call, String subQueryAlias) {
    if (!(call.getOperandList().get(0) instanceof SqlIdentifier)) {
      return false;
    }
    SqlIdentifier sqlIdentifier = (SqlIdentifier) call.getOperandList().get(0);
    return sqlIdentifier.names.size() == 2 && !Objects.equals(sqlIdentifier.names.get(0),
        subQueryAlias);
  }

  private void addAxisNodeOperand(Set<SqlNode> modifiedAxisNodeList, SqlBasicCall call,
      Aggregate e) {
    String subQueryAlias = getSubQueryAlias(e.getInput().getTraitSet());
    if (hasSameAliasNotInAxisColumn(call, subQueryAlias)) {
      SqlIdentifier columnIdentifier =
          new SqlIdentifier(((SqlIdentifier) call.getOperandList().get(0)).names.get(1), pos);
      modifiedAxisNodeList.add(
          SqlStdOperatorTable.LOWER.createCall(SqlParserPos.ZERO,
          columnIdentifier));
    } else {
      modifiedAxisNodeList.add(call);
    }
  }

  private SqlNode extractSecondOperand(SqlBasicCall sqlBasicCall) {
    SqlNode firstOperand = sqlBasicCall.operand(0);
    if (firstOperand instanceof SqlCase) {
      SqlCase sqlCase = (SqlCase) firstOperand;
      List<SqlNode> whenOperands = sqlCase.getWhenOperands();
      if (!whenOperands.isEmpty()) {
        SqlNode when = whenOperands.get(0);
        if (when instanceof SqlBasicCall) {
          SqlBasicCall whenCall = (SqlBasicCall) when;
          List<SqlNode> whenCallOperands = whenCall.getOperandList();
          if (whenCallOperands.size() > 1) {
            return whenCallOperands.get(1);
          }
        }
      }
    }
    List<SqlNode> operands = sqlBasicCall.getOperandList();
    return operands.size() > 1 ? operands.get(1) : null;
  }
}
