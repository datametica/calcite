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
import org.apache.calcite.plan.RelTrait;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.SubQueryAliasTrait;
import org.apache.calcite.plan.SubQueryAliasTraitDef;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlPivot;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.fun.SqlCase;
import org.apache.calcite.sql.fun.SqlCountAggFunction;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.util.Util;

import org.checkerframework.checker.nullness.qual.Nullable;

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

    SqlNodeList pivotSelectList = SqlNodeList.EMPTY;
    List<SqlNode> inValues = distinctInValues(pivotInClauseValueNodes);
    List<String> valueAliases = inValueAliases(inValues);
    int aggregateCount = inValues.isEmpty() ? 0 : e.getAggCallList().size() / inValues.size();
    if (valueAliases != null && aggregateCount > 1
        && aggregateCount * inValues.size() == e.getAggCallList().size()) {
      List<String> aggAliases = aggregateAliases(e, valueAliases.get(0), aggregateCount);
      pivotAggregateColumnList = aliasedAggregateNodes(e, aggAliases);
      pivotInClauseValueNodes = new SqlNodeList(inValues, pos);
      pivotSelectList =
          pivotColumnSelectList(e, builder.context.dialect, valueAliases, aggAliases,
              axisNodeList);
    }

    //create Pivot Node
    return wrapSqlPivotInSqlSelectSqlNode(builder, query, pivotAggregateColumnList,
        axisNodeList, pivotInClauseValueNodes, pivotSelectList);
  }

  private SqlNode wrapSqlPivotInSqlSelectSqlNode(
      SqlImplementor.Builder builder, SqlNode query, SqlNodeList pivotAggregateColumnList,
      SqlNodeList axisNodeList, SqlNodeList pivotInClauseValueNodes, SqlNodeList selectList) {
    SqlPivot sqlPivot =
        new SqlPivot(pos, query, pivotAggregateColumnList, axisNodeList, pivotInClauseValueNodes);
    SqlNode sqlTableAlias = sqlPivot;
    if (pivotTableAlias != null && builder.context.dialect.supportsPivotTableAlias()) {
      sqlTableAlias =
          SqlStdOperatorTable.AS.createCall(pos, sqlPivot,
              new SqlIdentifier(pivotTableAlias, pos));
    }
    SqlNode select =
        new SqlSelect(SqlParserPos.ZERO, null, selectList, sqlTableAlias,
            null, null, null, null, builder.select.getOrderList(),
            null, null, SqlNodeList.EMPTY);
    return select;
  }

  /** The IN items once each, in order: an aggregate call per value repeats them. */
  private static List<SqlNode> distinctInValues(SqlNodeList inClauseValueNodes) {
    Map<String, SqlNode> distinct = new LinkedHashMap<>();
    for (SqlNode inValue : inClauseValueNodes) {
      distinct.putIfAbsent(inValue.toString(), inValue);
    }
    return new ArrayList<>(distinct.values());
  }

  /** The alias of each IN item ({@code 'SUB1' AS SUB1}), or null when one has none. */
  private static @Nullable List<String> inValueAliases(List<SqlNode> inValues) {
    List<String> aliases = new ArrayList<>();
    for (SqlNode inValue : inValues) {
      if (!(inValue instanceof SqlBasicCall)
          || ((SqlBasicCall) inValue).getOperator() != SqlStdOperatorTable.AS
          || !(((SqlBasicCall) inValue).operand(1) instanceof SqlIdentifier)) {
        return null;
      }
      aliases.add(((SqlIdentifier) ((SqlBasicCall) inValue).operand(1)).getSimple());
    }
    return aliases;
  }

  /**
   * The alias of each aggregate of a PIVOT with several aggregates. RelBuilder
   * names a pivot column {@code <value alias>_<aggregate alias>}, so the alias is
   * what follows the first value alias in the name of the first value's calls.
   * An aggregate without one gets a new alias: a PIVOT with several aggregates
   * needs an alias on each of them.
   */
  private static List<String> aggregateAliases(Aggregate e, String firstValueAlias,
      int aggregateCount) {
    List<@Nullable String> sourceAliases = new ArrayList<>();
    for (int i = 0; i < aggregateCount; i++) {
      String name = e.getAggCallList().get(i).name;
      String prefix = firstValueAlias + "_";
      sourceAliases.add(name != null && name.length() > prefix.length()
          && name.regionMatches(true, 0, prefix, 0, prefix.length())
          ? name.substring(prefix.length()) : null);
    }
    List<String> aliases = new ArrayList<>();
    for (int i = 0; i < aggregateCount; i++) {
      String alias = sourceAliases.get(i);
      if (alias == null) {
        int suffix = i + 1;
        alias = "agg" + suffix;
        while (sourceAliases.contains(alias) || aliases.contains(alias)) {
          alias = "agg" + ++suffix;
        }
      }
      aliases.add(alias);
    }
    return aliases;
  }

  private SqlNodeList aliasedAggregateNodes(Aggregate e, List<String> aggAliases) {
    SqlNodeList aggregateNodes = new SqlNodeList(pos);
    for (int i = 0; i < aggAliases.size(); i++) {
      AggregateCall aggCall = e.getAggCallList().get(i);
      List<SqlNode> arguments = new ArrayList<>();
      for (int arg : aggCall.getArgList()) {
        arguments.add(
            new SqlIdentifier(e.getInput().getRowType().getFieldNames().get(arg), pos));
      }
      if (arguments.isEmpty()) {
        arguments.add(SqlIdentifier.STAR);
      }
      SqlNode aggregate =
          aggCall.getAggregation().createCall(
              aggCall.isDistinct() ? SqlSelectKeyword.DISTINCT.symbol(pos) : null,
              pos, arguments);
      aggregateNodes.add(
          SqlStdOperatorTable.AS.createCall(pos, aggregate,
              new SqlIdentifier(aggAliases.get(i), pos)));
    }
    return aggregateNodes;
  }

  /**
   * The select list over a PIVOT with several aggregates. It renames each pivot
   * column from the name the target dialect gives it
   * ({@link SqlDialect#getPivotColumnName}) to the name of the pivot field, or
   * is empty ({@code SELECT *}) when the names are the same.
   */
  private SqlNodeList pivotColumnSelectList(Aggregate e, SqlDialect dialect,
      List<String> valueAliases, List<String> aggAliases, SqlNodeList axisNodeList) {
    List<String> fieldNames = e.getRowType().getFieldNames();
    int groupCount = e.getGroupCount();
    Set<String> consumedColumns = pivotConsumedColumns(e, axisNodeList);
    SqlNodeList selectList = new SqlNodeList(pos);
    for (int i = 0; i < groupCount; i++) {
      if (!consumedColumns.contains(fieldNames.get(i).toUpperCase(Locale.ROOT))) {
        selectList.add(new SqlIdentifier(fieldNames.get(i), pos));
      }
    }
    boolean renamed = false;
    for (int i = 0; i < e.getAggCallList().size(); i++) {
      String pivotColumnName =
          dialect.getPivotColumnName(valueAliases.get(i / aggAliases.size()),
              aggAliases.get(i % aggAliases.size()));
      String fieldName = fieldNames.get(groupCount + i);
      if (pivotColumnName.equals(fieldName)) {
        selectList.add(new SqlIdentifier(fieldName, pos));
      } else {
        renamed = true;
        selectList.add(
            SqlStdOperatorTable.AS.createCall(pos, new SqlIdentifier(pivotColumnName, pos),
                new SqlIdentifier(fieldName, pos)));
      }
    }
    return renamed ? selectList : SqlNodeList.EMPTY;
  }

  /** The source columns a PIVOT consumes, in upper case: the FOR columns and the
   * aggregate arguments. The PIVOT output does not have them. */
  private static Set<String> pivotConsumedColumns(Aggregate e, SqlNodeList axisNodeList) {
    Set<String> columns = new HashSet<>();
    axisNodeList.accept(new SqlShuttle() {
      @Override public SqlNode visit(SqlIdentifier identifier) {
        columns.add(Util.last(identifier.names).toUpperCase(Locale.ROOT));
        return identifier;
      }
    });
    List<String> inputFieldNames = e.getInput().getRowType().getFieldNames();
    for (AggregateCall aggCall : e.getAggCallList()) {
      for (int arg : aggCall.getArgList()) {
        columns.add(inputFieldNames.get(arg).toUpperCase(Locale.ROOT));
      }
    }
    return columns;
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
    AggregateCall firstAggCall = e.getAggCallList().get(0);
    SqlNode aggFunctionNode =
        firstAggCall.getAggregation().createCall(
            firstAggCall.isDistinct() ? SqlSelectKeyword.DISTINCT.symbol(pos) : null,
            pos, tempNode);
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
