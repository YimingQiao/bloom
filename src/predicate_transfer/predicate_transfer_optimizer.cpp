#include "predicate_transfer/grouped_order_optimizer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/planner/bound_statement.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_dependent_join.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "predicate_transfer/post_transfer_join_optimizer.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "predicate_transfer/predicate_transfer_optimizer.hpp"
#include "predicate_transfer/materialized_cte_lifter.hpp"
#include "predicate_transfer/bloom_log.hpp"
#include "predicate_transfer/table_operator_manager.hpp"
#include "predicate_transfer/transfer_plan/excitation_graph/excitation_graph_manager.hpp"
#include "predicate_transfer/filter/table_filter.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/common/string_util.hpp"

#include "duckdb/optimizer/empty_result_pullup.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

static bool ContainsRecursiveCTE(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return true;
	}
	for (auto &child : op.children) {
		if (ContainsRecursiveCTE(*child)) {
			return true;
		}
	}
	return false;
}

//! Bloom executes predicates while sampling and materializing during
//! optimization. A volatile expression (nextval, random, or a side-effecting
//! UDF) must therefore stay on DuckDB's normal execution path, where it is
//! evaluated exactly as prescribed by the final physical plan.
static bool ContainsVolatileExpression(LogicalOperator &op) {
	bool found = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expression) {
		if (*expression && (*expression)->IsVolatile()) {
			found = true;
		}
	});
	if (found) {
		return true;
	}
	for (auto &child : op.children) {
		if (ContainsVolatileExpression(*child)) {
			return true;
		}
	}
	return false;
}

static bool IsReadOnlyGroupPlan(const LogicalOperator &op, bool allow_mark = false) {
	if (op.type == LogicalOperatorType::LOGICAL_EXPLAIN && op.children.size() == 1) {
		return IsReadOnlyGroupPlan(*op.children[0], allow_mark);
	}
	if ((op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN && !(allow_mark && op.Cast<LogicalDependentJoin>().join_type == JoinType::MARK)) || op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
	    op.type == LogicalOperatorType::LOGICAL_COPY_TO_FILE || op.type == LogicalOperatorType::LOGICAL_COPY_DATABASE ||
	    op.type == LogicalOperatorType::LOGICAL_SECURE_VIEW || op.type >= LogicalOperatorType::LOGICAL_INSERT) {
		return false;
	}
	for (auto &child : op.children) {
		if (!IsReadOnlyGroupPlan(*child, allow_mark)) {
			return false;
		}
	}
	return true;
}

// Either input can supply a unique key when the opposite input can match
// at most once. Unmatched rows may repeat NULL, which COUNT ignores.
static bool UniqueNonNullJoinKey(LogicalOperator &input, ColumnBinding key) {
	if (input.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = input.Cast<LogicalGet>();
		return get.function.GetName() == "seq_scan" && TableOperatorManager::IsPrimaryKeyColumn(get, key) &&
		       get.GetColumnType(get.GetColumnIndex(key)).IsIntegral();
	}
	if (input.type == LogicalOperatorType::LOGICAL_FILTER) {
		return UniqueNonNullJoinKey(*input.children[0], key);
	}
	if (input.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return false;
	}
	auto &join = input.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::INNER && join.join_type != JoinType::LEFT && join.join_type != JoinType::RIGHT) {
		return false;
	}
	for (idx_t side = 0; side < 2; ++side) {
		auto &source = *input.children[side];
		auto &other = *input.children[1 - side];
		if (other.type != LogicalOperatorType::LOGICAL_GET || !UniqueNonNullJoinKey(source, key)) {
			continue;
		}
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			auto &arg = side ? condition.GetLHS() : condition.GetRHS();
			if (arg.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
			    UniqueNonNullJoinKey(other, arg.Cast<BoundColumnRefExpression>().Binding())) {
				return true;
			}
		}
	}
	return false;
}

// A 0/1 indicator can be summed per key and then across preserved rows.
// Evaluate its NULL-extended value once for outer rows with no match.
// Fold literal casts and arithmetic on a copy before checking whether a
// preserved-side predicate could throw when evaluated at a different point.
static void FoldGroupConstants(ClientContext &context, unique_ptr<Expression> &expr) {
	ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) { FoldGroupConstants(context, child); });
	if (expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION || !expr->IsFoldable() ||
	    expr->IsVolatile() || expr->HasParameter()) {
		return;
	}
	auto &fn = expr->Cast<BoundFunctionExpression>().Function();
	if (expr->GetExpressionType() != ExpressionType::OPERATOR_CAST &&
	    (fn.GetCatalogName() != "system" || fn.GetSchemaName() != "main" ||
	     (fn.GetName() != "+" && fn.GetName() != "-"))) {
		return;
	}
	for (auto &child : expr->Cast<BoundFunctionExpression>().GetChildren()) {
		if (child->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
			return;
		}
	}
	Value result;
	if (ExpressionExecutor::TryEvaluateScalar(context, *expr, result)) {
		expr = make_uniq<BoundConstantExpression>(std::move(result));
	}
}

static bool ClassifyIndicator(ClientContext &context, Expression &expr, TableIndex fact,
                              const vector<ColumnBinding> &left, bool &is_right, Value &missing) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CASE || expr.IsVolatile() ||
	    expr.HasSubquery() || expr.HasParameter() || expr.GetReturnType() != LogicalType::INTEGER) {
		return false;
	}
	auto normalized = expr.Copy();
	FoldGroupConstants(context, normalized);
	if (normalized->CanThrow()) {
		return false;
	}
	auto binary = [](const Expression &e) {
		if (e.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
			return false;
		}
		auto &v = e.Cast<BoundConstantExpression>().GetValue();
		return !v.IsNull() && (v.GetValue<int32_t>() == 0 || v.GetValue<int32_t>() == 1);
	};
	auto &cases = normalized->Cast<BoundCaseExpression>();
	if (!binary(cases.Else())) {
		return false;
	}
	for (auto &check : cases.CaseChecks()) {
		if (!binary(*check.then_expr)) {
			return false;
		}
	}
	bool legal = true, uses_left = false;
	is_right = false;
	ExpressionIterator::EnumerateExpression(normalized, [&](unique_ptr<Expression> &part) {
		if (part->GetExpressionType() == ExpressionType::BOUND_REF) {
			legal = false;
		} else if (part->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			auto &col = part->Cast<BoundColumnRefExpression>();
			bool l = std::find(left.begin(), left.end(), col.Binding()) != left.end();
			bool r = col.Binding().table_index == fact;
			legal &= !col.Depth() && (l || r);
			uses_left |= l;
			is_right |= r;
			part = make_uniq<BoundConstantExpression>(Value(col.GetReturnType()));
		}
	});
	return legal && (uses_left != is_right) && (!is_right ||
	       (ExpressionExecutor::TryEvaluateScalar(context, *normalized, missing) && !missing.IsNull()));
}

// The product of a signed value up to 32 bits and a BIGINT match count
// fits in HUGEINT. A NULL value stays NULL for every duplicated row.
static bool IsPreservedSumValue(ClientContext &context, const Expression &arg, const vector<ColumnBinding> &left) {
	auto kind = arg.GetReturnType().id();
	if (kind != LogicalTypeId::TINYINT && kind != LogicalTypeId::SMALLINT && kind != LogicalTypeId::INTEGER) {
		return false;
	}
	auto col = &arg;
	if (arg.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
		auto &children = arg.Cast<BoundOperatorExpression>().GetChildren();
		if (children.size() != 2) {
			return false;
		}
		auto fallback = children[1]->Copy();
		FoldGroupConstants(context, fallback);
		if (fallback->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
			return false;
		}
		col = children[0].get();
	}
	if (col->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return false;
	}
	auto &ref = col->Cast<BoundColumnRefExpression>();
	return !ref.Depth() && std::find(left.begin(), left.end(), ref.Binding()) != left.end();
}

// When the group contains the left join key, all of its rows see the same
// set of matching right keys. Count that set once, before joining it to an
// already expanded input. Other distinct counts ignore the removed copies.
static void PregroupOuterCounts(PlannerExtensionInput &input, LogicalOperator &op) {
	for (auto &child : op.children) {
		PregroupOuterCounts(input, *child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}
	auto &group = op.Cast<LogicalAggregate>();
	auto &source = *group.children[0];
	const bool filtered = source.type == LogicalOperatorType::LOGICAL_FILTER;
	auto &join_input = filtered ? *source.children[0] : source;
	if (join_input.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = join_input.Cast<LogicalComparisonJoin>();
	if (group.expressions.size() < 2 || group.grouping_sets.size() > 1 || !group.grouping_functions.empty() ||
	    (group.grouping_sets.size() == 1 && group.grouping_sets[0].size() != group.groups.size()) ||
	    join.join_type != JoinType::LEFT || join.conditions.size() != 1 || join.HasProjectionMap() ||
	    join.children[0]->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	    join.children[1]->type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &fact = join.children[1]->Cast<LogicalGet>();
	auto &on = join.conditions[0];
	if (!on.IsComparison() || on.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
	    on.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    on.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return;
	}
	auto fk = on.GetRHS().Cast<BoundColumnRefExpression>().Binding();
	if (fact.function.GetName() != "seq_scan" || fk.table_index != fact.table_index ||
	    TableOperatorManager::IsPrimaryKeyColumn(fact, fk)) {
		return;
	}
	bool grouped_on_key = false;
	auto left = join.children[0]->GetColumnBindings();
	if (filtered) {
		if (!source.Cast<LogicalFilter>().projection_map.empty()) {
			return;
		}
		for (auto &predicate : source.expressions) {
			if (predicate->CanThrow()) {
				auto checked = predicate->Copy();
				FoldGroupConstants(input.context, checked);
				if (checked->CanThrow()) {
					return;
				}
			}
			if (predicate->IsVolatile() || predicate->HasSubquery() || predicate->HasParameter()) {
				return;
			}
			bool preserved_only = true;
			ExpressionIterator::EnumerateExpression(predicate, [&](unique_ptr<Expression> &expr) {
				if (expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
					auto &col = expr->Cast<BoundColumnRefExpression>();
					preserved_only &= !col.Depth() && std::find(left.begin(), left.end(), col.Binding()) != left.end();
				} else if (expr->GetExpressionType() == ExpressionType::BOUND_REF) {
					preserved_only = false;
				}
			});
			if (!preserved_only) {
				return;
			}
		}
	}

	for (auto &key : group.groups) {
		if (key->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return;
		}
		auto id = key->Cast<BoundColumnRefExpression>().Binding();
		if (std::find(left.begin(), left.end(), id) == left.end()) {
			return;
		}
		grouped_on_key |= id == on.GetLHS().Cast<BoundColumnRefExpression>().Binding();
	}
	if (!grouped_on_key) {
		return;
	}
	struct Partial {
		idx_t slot;
		Identifier combine;
		Value missing;
	};
	vector<Partial> counts;
	vector<idx_t> weighted;
	for (idx_t i = 0; i < group.expressions.size(); ++i) {
		auto &agg = group.expressions[i]->Cast<BoundAggregateExpression>();
		auto &fn = agg.Function();
		auto &args = agg.GetChildren();
		if (agg.GetFilter() || agg.GetOrderBys() || args.empty() ||
		    agg.StateExportMode() != AggregateStateExportMode::NONE || fn.GetCatalogName() != "system" ||
		    fn.GetSchemaName() != "main") {
			return;
		}
		// All rows of this group have the same right-side multiplicity.
		// Repetition preserves an integral average and left-only DISTINCT
		// collections. The latter have no specified input order here.
		if (!agg.IsDistinct() && fn.GetName() == "avg" && args.size() == 1 &&
		    IsPreservedSumValue(input.context, *args[0], left)) {
			continue;
		}
		if (agg.IsDistinct() && (fn.GetName() == "string_agg" || fn.GetName() == "list" || fn.GetName() == "array_agg")) {
			bool has_left = false;
			for (auto &arg : args) {
				if (arg->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
					continue;
				}
				if (arg->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
					return;
				}
				auto &ref = arg->Cast<BoundColumnRefExpression>();
				if (ref.Depth() || std::find(left.begin(), left.end(), ref.Binding()) == left.end()) {
					return;
				}
				has_left = true;
			}
			if (!has_left) {
				return;
			}
			continue;
		}
		if (args.size() != 1) {
			return;
		}
		if (!agg.IsDistinct() && (fn.GetName() == "max" || fn.GetName() == "min") &&
		    args[0]->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			auto &col = args[0]->Cast<BoundColumnRefExpression>();
			if (col.Depth() || !col.GetReturnType().IsIntegral()) {
				return;
			}
			if (col.Binding().table_index == fact.table_index) {
				counts.push_back({i, fn.GetName(), Value(agg.GetReturnType())});
				continue;
			}
			if (std::find(left.begin(), left.end(), col.Binding()) != left.end()) {
				continue;
			}
			return;
		}
		if (!agg.IsDistinct() && fn.GetName() == "sum" && agg.GetReturnType() == LogicalType::HUGEINT) {
			if (IsPreservedSumValue(input.context, *args[0], left)) {
				weighted.push_back(i);
				continue;
			}
			Value missing;
			bool right;
			if (!ClassifyIndicator(input.context, *args[0], fact.table_index, left, right, missing)) {
				return;
			}
			if (right) {
				counts.push_back({i, Identifier("sum"), Value::HUGEINT(hugeint_t(missing.GetValue<int32_t>()))});
			} else {
				weighted.push_back(i);
			}
			continue;
		}
		if (!agg.IsDistinct() || fn.GetName() != "count" ||
		    args[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return;
		}
		auto col = args[0]->Cast<BoundColumnRefExpression>().Binding();
		if (col.table_index == fact.table_index) {
			if (!UniqueNonNullJoinKey(fact, col)) {
				return;
			}
			counts.push_back({i, Identifier("max"), Value::BIGINT(0)});
		} else if (std::find(left.begin(), left.end(), col) == left.end()) {
			return;
		}
	}
	if ((counts.empty() && weighted.empty()) || counts.size() == group.expressions.size()) {
		return;
	}
	auto group_index = input.binder.GenerateTableIndex();
	auto aggregate_index = input.binder.GenerateTableIndex();
	vector<unique_ptr<Expression>> inner_counts;
	FunctionBinder binder(input.context);
	for (auto &entry : counts) {
		auto &count = group.expressions[entry.slot];
		auto type = count->GetReturnType();
		auto coalesce = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, type);
		coalesce->GetChildrenMutable().push_back(make_uniq<BoundColumnRefExpression>(
		    type, ColumnBinding(aggregate_index, ProjectionIndex(inner_counts.size()))));
		coalesce->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(entry.missing));
		vector<unique_ptr<Expression>> args;
		args.push_back(std::move(coalesce));
		auto aggregate = GetBuiltinAggregateFunction(input.context, entry.combine, {type});
		auto maximum = binder.BindAggregateFunction(std::move(aggregate), std::move(args), nullptr, AggregateType::NON_DISTINCT);
		maximum->SetAlias(count->GetAlias());
		count->Cast<BoundAggregateExpression>().GetAggregateTypeMutable() = AggregateType::NON_DISTINCT;
		inner_counts.push_back(std::move(count));
		count = std::move(maximum);
	}
	if (!weighted.empty()) {
		auto weight_binding = ColumnBinding(aggregate_index, ProjectionIndex(inner_counts.size()));
		vector<unique_ptr<Expression>> empty;
		inner_counts.push_back(binder.BindAggregateFunction(GetBuiltinAggregateFunction(input.context, "count_star", {}),
		                                                  std::move(empty)));
		for (auto idx : weighted) {
			auto &expr = group.expressions[idx];
			auto &indicator = expr->Cast<BoundAggregateExpression>().GetChildren()[0];
			auto weight = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::BIGINT);
			weight->GetChildrenMutable().push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, weight_binding));
			weight->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(1)));
			vector<unique_ptr<Expression>> args;
			if (indicator->GetExpressionClass() == ExpressionClass::BOUND_CASE) {
				auto yes = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, indicator->Copy(),
				                                            make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
				args.push_back(make_uniq<BoundCaseExpression>(std::move(yes), std::move(weight),
				                                             make_uniq<BoundConstantExpression>(Value::BIGINT(0))));
			} else {
				vector<unique_ptr<Expression>> factors;
				factors.push_back(BoundCastExpression::AddCastToType(input.context, indicator->Copy(), LogicalType::HUGEINT));
				factors.push_back(BoundCastExpression::AddCastToType(input.context, std::move(weight), LogicalType::HUGEINT));
				args.push_back(BindBuiltinScalarExpression(input.context, "*", std::move(factors)));
			}
			auto function = GetBuiltinAggregateFunction(input.context, "sum", {args[0]->GetReturnType()});
			auto sum = binder.BindAggregateFunction(std::move(function), std::move(args));
			sum->SetAlias(expr->GetAlias());
			expr = std::move(sum);
		}
	}
	auto partial = make_uniq<LogicalAggregate>(group_index, aggregate_index, std::move(inner_counts));
	partial->groups.push_back(on.GetRHS().Copy());
	partial->children.push_back(std::move(join.children[1]));
	partial->ResolveOperatorTypes();
	auto group_ref = make_uniq<BoundColumnRefExpression>(on.GetRHS().GetReturnType(),
	                                                     ColumnBinding(group_index, ProjectionIndex(0)));
	join.conditions[0] = JoinCondition(on.GetLHS().Copy(), std::move(group_ref), ExpressionType::COMPARE_EQUAL);
	join.children[1] = std::move(partial);
	join.ResolveOperatorTypes();
	if (filtered) {
		source.ResolveOperatorTypes();
	}
}

static void PregroupIndependentDefinitions(PlannerExtensionInput &input, LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && IsReadOnlyGroupPlan(*op.children[0]) &&
	    !op.children[0]->HasSideEffects() && !ContainsVolatileExpression(*op.children[0])) {
		PregroupOuterCounts(input, *op.children[0]);
		PregroupIndependentDefinitions(input, *op.children[1]);
		return;
	}
	for (auto &child : op.children) {
		PregroupIndependentDefinitions(input, *child);
	}
}

// A probe key matching alternative columns of the same build tuple needs one
// match per tuple, including when both columns contain the probe key.
static void RewriteAlternativeKeyJoins(PlannerExtensionInput &input, unique_ptr<LogicalOperator> &op) {
	for (auto &child : op->children) {
		RewriteAlternativeKeyJoins(input, child);
	}
	if (op->type != LogicalOperatorType::LOGICAL_ANY_JOIN) {
		return;
	}
	auto &join = op->Cast<LogicalAnyJoin>();
	if ((join.join_type != JoinType::LEFT && join.join_type != JoinType::INNER) ||
	    join.children[1]->type != LogicalOperatorType::LOGICAL_GET ||
	    join.condition->GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
		return;
	}
	auto &rhs = join.children[1]->Cast<LogicalGet>();
	auto table = rhs.GetTable();
	if (!table || !table->IsDuckTable() || join.HasSideEffects()) {
		return;
	}
	auto left_bindings = join.children[0]->GetColumnBindings();
	const BoundColumnRefExpression *common = nullptr;
	vector<unique_ptr<Expression>> values;
	for (auto &test : join.condition->Cast<BoundConjunctionExpression>().GetChildren()) {
		if (test->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
			return;
		}
		auto &cmp = test->Cast<BoundFunctionExpression>();
		auto &lhs = BoundComparisonExpression::Left(cmp);
		auto &right = BoundComparisonExpression::Right(cmp);
		if (lhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    right.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return;
		}
		auto *key = &lhs.Cast<BoundColumnRefExpression>();
		auto *value = &right.Cast<BoundColumnRefExpression>();
		if (key->Binding().table_index == rhs.table_index) {
			std::swap(key, value);
		}
		if (key->Depth() || value->Depth() || value->Binding().table_index != rhs.table_index ||
		    std::find(left_bindings.begin(), left_bindings.end(), key->Binding()) == left_bindings.end() ||
		    (common && common->Binding() != key->Binding()) || !key->GetReturnType().IsIntegral() ||
		    key->GetReturnType() != value->GetReturnType()) {
			return;
		}
		common = key;
		values.push_back(value->Copy());
	}
	if (!common || values.size() < 2) {
		return;
	}
	auto &system = Catalog::GetSystemCatalog(input.context);
	auto lookup = [&](const Identifier &name) {
		return Catalog::GetEntry<ScalarFunctionCatalogEntry>(
		    input.context, QualifiedName(system.GetName(), Identifier::DefaultSchema(), name), OnEntryNotFound::RETURN_NULL);
	};
	auto make_list = lookup("list_value");
	auto deduplicate = lookup("list_distinct");
	if (!make_list || !deduplicate) {
		return;
	}
	FunctionBinder binder(input.context);
	ErrorData error;
	auto list = binder.BindScalarFunction(*make_list, std::move(values), error);
	if (!list) {
		return;
	}
	vector<unique_ptr<Expression>> args;
	args.push_back(std::move(list));
	auto distinct = binder.BindScalarFunction(*deduplicate, std::move(args), error);
	if (!distinct) {
		return;
	}
	auto count = rhs.GetColumnBindings().size();
	auto unnest = make_uniq<LogicalUnnest>(input.binder.GenerateTableIndex());
	auto expr = make_uniq<BoundUnnestExpression>(common->GetReturnType());
	expr->ChildMutable() = std::move(distinct);
	unnest->expressions.push_back(std::move(expr));
	auto result = make_uniq<LogicalComparisonJoin>(join.join_type);
	auto expanded_key = make_uniq<BoundColumnRefExpression>(common->GetReturnType(),
	                                                       ColumnBinding(unnest->unnest_index, ProjectionIndex(0)));
	result->conditions.emplace_back(common->Copy(), std::move(expanded_key), ExpressionType::COMPARE_EQUAL);
	LogicalJoin::MoveJoinState(join, *result);
	if (result->right_projection_map.empty()) {
		for (idx_t i = 0; i < count; ++i) {
			result->right_projection_map.emplace_back(i);
		}
	}
	unnest->children.push_back(std::move(join.children[1]));
	result->children.push_back(std::move(join.children[0]));
	result->children.push_back(std::move(unnest));
	op = std::move(result);
}

// General relational rewrites that run on the bound plan before SSPT.
static void ApplyNonTransferOptimizations(PlannerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	if (!IsReadOnlyGroupPlan(*plan)) {
		if (plan->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && !plan->HasSideEffects() &&
		    !ContainsVolatileExpression(*plan) &&
		    !Optimizer::OptimizerDisabled(input.context, OptimizerType::DISTINCT_AGGREGATE_REWRITE)) {
			PregroupIndependentDefinitions(input, *plan);
		}
		return;
	}
	Value rewrite_keys;
	if (!Optimizer::OptimizerDisabled(input.context, OptimizerType::JOIN_ORDER) &&
	    input.context.TryGetCurrentSetting("bloom_alternative_key_hash_join", rewrite_keys) && rewrite_keys.GetValue<bool>()) {
		RewriteAlternativeKeyJoins(input, plan);
	}
	if (!Optimizer::OptimizerDisabled(input.context, OptimizerType::DISTINCT_AGGREGATE_REWRITE) &&
	    !plan->HasSideEffects() && !ContainsVolatileExpression(*plan)) {
		PregroupOuterCounts(input, *plan);
	}
}

void PredicateTransferOptimizer::RewriteBoundStatement(PlannerExtensionInput &input, BoundStatement &statement) {
	auto &plan = statement.plan;
	if (!plan) {
		return;
	}
	Value enabled;
	if (!Settings::Get<EnableOptimizerSetting>(input.context) || Optimizer::OptimizerDisabled(input.context, OptimizerType::EXTENSION) ||
	    (input.context.TryGetCurrentSetting("enable_bloom", enabled) && !enabled.GetValue<bool>())) {
		return;
	}
	ApplyNonTransferOptimizations(input, plan);
}

//! Prepared samples are keyed to committed table storage, while optimizer-time
//! materialization and late row IDs would observe transaction-local state.
//! Avoid mixing those snapshots: leave the entire scope to DuckDB until the
//! transaction has been committed or rolled back.
static bool HasUncommittedChanges(const LogicalOperator &op, ClientContext &context) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto table = op.Cast<LogicalGet>().GetTable();
		if (table) {
			auto &storage = table->GetStorage();
			auto &transaction = DuckTransaction::Get(context, storage.GetAttached());
			if (transaction.ChangesMade()) {
				return true;
			}
		}
	}
	for (auto &child : op.children) {
		if (HasUncommittedChanges(*child, context)) {
			return true;
		}
	}
	return false;
}

static bool IsReadOnlyParquetScan(const LogicalGet &get) {
	auto function_name = get.function.GetName().GetIdentifierName();
	if ((!StringUtil::CIEquals(function_name, "parquet_scan") &&
	     !StringUtil::CIEquals(function_name, "read_parquet")) ||
	    !get.function.get_partition_stats) {
		return false;
	}
	for (auto &entry : get.virtual_columns) {
		if (StringUtil::CIEquals(entry.second.name.GetIdentifierName(), "file_row_number")) {
			return true;
		}
	}
	return false;
}

//! Structured skip events are useful only for scopes that could plausibly run
//! Bloom. Requiring two supported sources keeps log-introspection table functions
//! from generating new Bloom rows while they scan the existing ones.
static idx_t CountMonitorableBloomSources(const LogicalOperator &op, bool allow_parquet) {
	idx_t count = 0;
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (get.GetTable() || (allow_parquet && IsReadOnlyParquetScan(get))) {
			count++;
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_CHUNK_GET) {
		count++;
	}
	for (auto &child : op.children) {
		count += CountMonitorableBloomSources(*child, allow_parquet);
	}
	return count;
}

//! Bloom executes selected subtrees during optimization. Keep that execution
//! away from plan nodes that cannot be evaluated as a self-contained snapshot:
//! recursive scopes and non-catalog table functions. DML/trigger plans are
//! also outside the extension's analytical-query scope. Catalog table scans
//! and in-memory data produced by a safely lifted CTE remain eligible.
//!
//! This check deliberately runs before MaterializedCTELifter. Once lifting has
//! started, an unsafe CTE definition may already have been copied or executed,
//! so detecting it afterwards is too late.
static const char *FindUnsupportedPlanFeature(const LogicalOperator &op, bool allow_parquet, bool runtime_unnest) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_DELETE:
	case LogicalOperatorType::LOGICAL_UPDATE:
	case LogicalOperatorType::LOGICAL_MERGE_INTO:
	case LogicalOperatorType::LOGICAL_TRIGGER:
		return "dml_or_trigger";
	case LogicalOperatorType::LOGICAL_GET:
		// GetTable() is non-null for a catalog table scan. External and
		// stateful table functions (read_csv, glob, replacement scans, etc.)
		// remain outside the safe domain. Parquet is read-only and exposes exact
		// row-group metadata plus file_row_number, so the storage-aware sampler
		// can execute a bounded scan without admitting arbitrary table functions.
		if (!op.Cast<LogicalGet>().GetTable() && !(allow_parquet && IsReadOnlyParquetScan(op.Cast<LogicalGet>())) &&
		    !(runtime_unnest && IsRuntimeUnnest(op))) {
			return "non_catalog_table_function";
		}
		break;
	default:
		break;
	}
	for (auto &child : op.children) {
		if (auto reason = FindUnsupportedPlanFeature(*child, allow_parquet, runtime_unnest)) {
			return reason;
		}
	}
	return nullptr;
}

//! Set operator at or below `op`, not descending into MATERIALIZED_CTE/RECURSIVE_CTE
//! definitions (those are their own PT scope).
static bool HasSetOperator(const LogicalOperator &op, bool &contains_union_all) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_UNION:
		if (op.Cast<LogicalSetOperation>().setop_all) {
			contains_union_all = true;
			break;
		}
		return true;
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
		return true;
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		// CTE definition lives in children[0]; skip it — it's a separate scope.
		return op.children.size() > 1 && HasSetOperator(*op.children[1], contains_union_all);
	default:
		break;
	}
	for (auto &child : op.children) {
		if (HasSetOperator(*child, contains_union_all)) {
			return true;
		}
	}
	return false;
}

static bool IsJoinNode(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
		return true;
	default:
		return false;
	}
}

//! Count join nodes in the subtree, stopping at CTE definition boundaries
//! (children[0] of MATERIALIZED_CTE / RECURSIVE_CTE belongs to a separate scope).
static idx_t CountJoins(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return op.children.size() > 1 ? CountJoins(*op.children[1]) : 0;
	}
	idx_t total = IsJoinNode(op) ? 1 : 0;
	for (auto &child : op.children) {
		total += CountJoins(*child);
	}
	return total;
}

//! Find the root-most join node in `op`, descending through non-join
//! operators. Returns nullptr if there is no join above the next scope break.
static LogicalOperator *FindTopJoin(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return op.children.size() > 1 ? FindTopJoin(*op.children[1]) : nullptr;
	}
	if (IsJoinNode(op)) {
		return &op;
	}
	for (auto &child : op.children) {
		if (auto *found = FindTopJoin(*child)) {
			return found;
		}
	}
	return nullptr;
}

//! Structure-only left-deep check: every join's right subtree contains no joins.
static bool AllJoinRightSidesAreLeaf(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return op.children.size() > 1 ? AllJoinRightSidesAreLeaf(*op.children[1]) : true;
	}
	if (IsJoinNode(op) && op.children.size() == 2 && CountJoins(*op.children[1]) > 0) {
		return false;
	}
	for (auto &child : op.children) {
		if (!AllJoinRightSidesAreLeaf(*child)) {
			return false;
		}
	}
	return true;
}

//! Scope is "skip-worthy left-deep" iff:
//!   (1) contains ≥1 join, (2) every join's right subtree is join-free,
//!   (3) the leftmost (deepest-left) table is ≥ 10× the largest right-side table.
static bool IsLeftDeepJoinTree(LogicalOperator &op, ClientContext &context) {
	if (CountJoins(op) == 0) {
		return false;
	}
	if (!AllJoinRightSidesAreLeaf(op)) {
		return false;
	}
	auto *top_join = FindTopJoin(op);
	if (!top_join) {
		return false;
	}
	// Walk down the left spine, collecting every right-side subtree's cardinality.
	idx_t max_right_card = 0;
	auto *cur = top_join;
	while (IsJoinNode(*cur) && cur->children.size() == 2) {
		auto right_card = cur->children[1]->EstimateCardinality(context);
		if (right_card > max_right_card) {
			max_right_card = right_card;
		}
		cur = cur->children[0].get();
	}
	// `cur` is now the leftmost leaf of the join spine.
	idx_t left_card = cur->EstimateCardinality(context);
	if (max_right_card == 0) {
		return false;
	}
	return left_card >= max_right_card * 10;
}

//! True for operators whose children[0] starts a new pipeline (the rows do
//! not flow straight through into the parent). Joins/cross-products are NOT
//! breakers for the LEFT path — the left child is the probe side.
static bool BreaksLeftPipeline(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		return true;
	default:
		return false;
	}
}

//! Table whose scan sits in the same pipeline as `op` via the left chain,
//! or INVALID_INDEX if no base-table scan is reached before a pipeline break.
static idx_t LeftPipelineTable(const LogicalOperator &op) {
	auto *cur = &op;
	while (!cur->children.empty()) {
		cur = cur->children[0].get();
		if (BreaksLeftPipeline(*cur)) {
			return DConstants::INVALID_INDEX;
		}
	}
	if (cur->type != LogicalOperatorType::LOGICAL_GET && cur->type != LogicalOperatorType::LOGICAL_CHUNK_GET) {
		return DConstants::INVALID_INDEX;
	}
	return TableOperatorManager::GetScalarTableIndex(*cur);
}

//! Tables whose scan shares a pipeline with an early-terminating operator
//! (TOP_N / LIMIT / MARK join) — Bloom skips their excitation.
static unordered_set<idx_t> ComputeProtectedTables(const LogicalOperator &plan) {
	unordered_set<idx_t> protect;
	auto try_mark = [&](const LogicalOperator &op) {
		auto tid = LeftPipelineTable(op);
		if (tid != DConstants::INVALID_INDEX) {
			protect.insert(tid);
		}
	};
	std::function<void(const LogicalOperator &)> walk = [&](const LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_TOP_N || op.type == LogicalOperatorType::LOGICAL_LIMIT) {
			try_mark(op);
		} else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
		           op.Cast<LogicalComparisonJoin>().join_type == JoinType::MARK) {
			try_mark(op);
		}
		for (auto &child : op.children) {
			walk(*child);
		}
	};
	walk(plan);
	return protect;
}

// DuckDB's pullup handles ordinary unary operators and joins. Carry exact
// emptiness through the additional boundaries exposed by post-SSPT rewrites.
static void PullUpTransferEmpties(unique_ptr<LogicalOperator> &op, unordered_set<idx_t> &empty_ctes) {
	if (op->type == LogicalOperatorType::LOGICAL_CTE_REF) {
		if (empty_ctes.count(op->Cast<LogicalCTERef>().cte_index.index)) {
			op = make_uniq<LogicalEmptyResult>(std::move(op));
		}
		return;
	}
	if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		PullUpTransferEmpties(op->children[0], empty_ctes);
		if (op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
			auto id = op->Cast<LogicalMaterializedCTE>().table_index.index;
			empty_ctes.insert(id);
			op = std::move(op->children[1]);
			PullUpTransferEmpties(op, empty_ctes);
			empty_ctes.erase(id);
			return;
		}
		PullUpTransferEmpties(op->children[1], empty_ctes);
	} else {
		for (auto &child : op->children) {
			PullUpTransferEmpties(child, empty_ctes);
		}
	}
	if (std::none_of(op->children.begin(), op->children.end(), [](const unique_ptr<LogicalOperator> &child) {
		    return child->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT;
	    })) {
		return;
	}
	switch (op->type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &agg = op->Cast<LogicalAggregate>();
		// An empty grouping set (including scalar COUNT) produces a row.
		if (agg.groups.empty() || std::any_of(agg.grouping_sets.begin(), agg.grouping_sets.end(),
		                                     [](const GroupingSet &set) { return set.empty(); })) {
			return;
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_UNNEST:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		break;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto type = op->Cast<LogicalComparisonJoin>().join_type;
		if (type == JoinType::RIGHT_SEMI ||
		    (type == JoinType::RIGHT && op->children[1]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT)) {
			break;
		}
		if (type != JoinType::INNER && type != JoinType::SEMI && type != JoinType::LEFT) {
			return;
		}
		[[fallthrough]];
	}
	default:
		op = EmptyResultPullup().Optimize(std::move(op));
		return;
	}
	op = make_uniq<LogicalEmptyResult>(std::move(op));
}

static const BoundColumnRefExpression *LookupColumn(const Expression &expr) {
	return expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF ? &expr.Cast<BoundColumnRefExpression>() : nullptr;
}

static bool IsPrimaryLookup(LogicalOperator &input, ColumnBinding key) {
	if (input.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &p = input.Cast<LogicalProjection>();
		if (key.table_index != p.table_index ||
		    std::any_of(p.expressions.begin(), p.expressions.end(), [](auto &expr) { return !LookupColumn(*expr); })) {
			return false;
		}
		return IsPrimaryLookup(*input.children[0], LookupColumn(p.GetExpression(key))->Binding());
	}
	if (input.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &scan = input.Cast<LogicalGet>();
	if (scan.function.GetName() != "seq_scan" || scan.table_filters.HasFilters() ||
	    !TableOperatorManager::IsPrimaryKeyColumn(scan, key)) {
		return false;
	}
	auto &column = scan.GetColumnIds()[key.column_index];
	return !column.HasChildren() && !column.HasType();
}

static bool ContainsColumn(const vector<ColumnBinding> &columns, ColumnBinding key) {
	return std::find(columns.begin(), columns.end(), key) != columns.end();
}

static void RestoreLookupLayout(unique_ptr<LogicalOperator> &op, unique_ptr<LogicalOperator> result,
                                const vector<ColumnBinding> &wanted) {
	auto available = result->GetColumnBindings();
	vector<ProjectionIndex> keep;
	for (auto &binding : wanted) {
		auto pos = std::find(available.begin(), available.end(), binding);
		D_ASSERT(pos != available.end());
		keep.emplace_back(pos - available.begin());
	}
	if (op->has_estimated_cardinality) {
		result->SetEstimatedCardinality(op->estimated_cardinality);
	}
	op = LogicalJoin::PromoteJoinSide(std::move(result), std::move(keep));
}

// A correlated scalar lookup on a primary key returns at most one row. If
// an equality above it rejects a missing lookup, both edges are inner joins.
// Evaluate the lookup on its keys before joining the independent input.
static void FactorScalarLookups(unique_ptr<LogicalOperator> &op) {
	for (auto &child : op->children) {
		FactorScalarLookups(child);
	}
	if (op->type != LogicalOperatorType::LOGICAL_FILTER || op->expressions.size() != 1 ||
	    op->expressions[0]->GetExpressionType() != ExpressionType::COMPARE_EQUAL ||
	    op->children[0]->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &single = op->children[0]->Cast<LogicalComparisonJoin>();
	if (single.join_type != JoinType::SINGLE || single.conditions.size() != 1 ||
	    single.children[0]->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return;
	}
	auto &cond = single.conditions[0];
	if (!cond.IsComparison() || (cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
	                            cond.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
		return;
	}
	auto *probe = LookupColumn(cond.GetLHS());
	auto *key = LookupColumn(cond.GetRHS());
	if (!probe || !key || !IsPrimaryLookup(*single.children[1], key->Binding())) {
		return;
	}
	auto &eq = op->expressions[0]->Cast<BoundFunctionExpression>();
	auto *left = LookupColumn(BoundComparisonExpression::Left(eq));
	auto *right = LookupColumn(BoundComparisonExpression::Right(eq));
	if (!left || !right) {
		return;
	}
	auto outputs = single.children[1]->GetColumnBindings();
	if (ContainsColumn(outputs, left->Binding())) {
		std::swap(left, right);
	}
	if (!ContainsColumn(outputs, right->Binding())) {
		return;
	}
	auto &cross = *single.children[0];
	auto keyed = ContainsColumn(cross.children[0]->GetColumnBindings(), probe->Binding()) ? 0U : 1U;
	auto independent = 1U - keyed;
	if (!ContainsColumn(cross.children[keyed]->GetColumnBindings(), probe->Binding()) ||
	    !ContainsColumn(cross.children[independent]->GetColumnBindings(), left->Binding())) {
		return;
	}
	auto wanted = op->GetColumnBindings();
	auto lookup = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	if (cross.children[keyed]->has_estimated_cardinality) {
		lookup->SetEstimatedCardinality(cross.children[keyed]->estimated_cardinality);
	}
	lookup->conditions.push_back(cond.Copy());
	// Build on the correlation keys. They contain no duplicates after
	// decorrelation in the common case; duplicates are valid here too.
	lookup->conditions[0].Swap();
	lookup->children.push_back(std::move(single.children[1]));
	lookup->children.push_back(std::move(cross.children[keyed]));
	auto hash_join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	hash_join->conditions.emplace_back(left->Copy(), right->Copy(), ExpressionType::COMPARE_EQUAL);
	hash_join->children.push_back(std::move(cross.children[independent]));
	hash_join->children.push_back(std::move(lookup));
	RestoreLookupLayout(op, std::move(hash_join), wanted);
}

// These rules need DuckDB's optimized operators and run before SSPT.
static void ApplyNonTransferOptimizations(Optimizer &optimizer, unique_ptr<LogicalOperator> &plan) {
	if (!optimizer.OptimizerDisabled(OptimizerType::TOP_N) && !plan->HasSideEffects()) {
		BoundOrderedProducts(optimizer.context, *plan);
	}
	if (!optimizer.OptimizerDisabled(OptimizerType::JOIN_ORDER) && !plan->HasSideEffects()) {
		FactorScalarLookups(plan);
	}
}

unique_ptr<LogicalOperator> PredicateTransferOptimizer::Optimize(unique_ptr<LogicalOperator> plan) {
	auto monitor_skips = BloomStructuredLoggingEnabled(optimizer.context) && CountJoins(*plan) > 0 &&
	                     CountMonitorableBloomSources(*plan, config.sampling.mode == RPTSamplingMode::INSTANT) >= 2;
	auto log_skip = [&](const char *reason) {
		if (config.log_transfer_steps) {
			fprintf(stderr, "[Bloom-Excitation] scope skipped: %s\n", reason);
		}
		if (monitor_skips) {
			LogBloomSkipped(optimizer.context, "eligibility", reason);
		}
	};

	// Bloom may introduce LogicalEmptyResult nodes. Respect
	// DuckDB's explicit optimizer setting: introducing empty inputs when
	// empty_result_pullup is disabled can suppress errors in unreachable
	// branches and observably change query semantics.
	if (optimizer.OptimizerDisabled(OptimizerType::EMPTY_RESULT_PULLUP)) {
		log_skip("empty_result_pullup_disabled");
		return plan;
	}

	if (ContainsRecursiveCTE(*plan)) {
		log_skip("recursive_cte");
		return plan;
	}

	if (auto reason = FindUnsupportedPlanFeature(*plan, config.sampling.mode == RPTSamplingMode::INSTANT,
	                                             !config.enable_materialized_cte_lifting)) {
		log_skip(reason);
		return plan;
	}

	if (HasUncommittedChanges(*plan, optimizer.context)) {
		log_skip("uncommitted_changes");
		return plan;
	}

	if (ContainsVolatileExpression(*plan)) {
		log_skip("volatile_expression");
		return plan;
	}

	ApplyNonTransferOptimizations(optimizer, plan);
	CTEPredicates forwarded;
	PushLocalCTEPredicates(*plan, forwarded);
	plan = OptimizeScope(std::move(plan), log_skip);
	if (!plan->HasSideEffects()) {
		unordered_set<idx_t> empty_ctes;
		PullUpTransferEmpties(plan, empty_ctes);
	}
	return plan;
}

// Install the consumers' existing predicates before SSPT samples the producer.
// Visit the use side first because a nested definition may reference an enclosing CTE.
void PredicateTransferOptimizer::PushLocalCTEPredicates(LogicalOperator &op, CTEPredicates &forwarded) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		PushLocalCTEPredicates(*op.children[1], forwarded);
		CTEPredicates predicates;
		CollectCTEPredicates(*op.children[1], op.Cast<LogicalMaterializedCTE>().table_index, predicates, &forwarded);
		PruneDependentUnnestDemand(op.Cast<LogicalMaterializedCTE>(), predicates);
		PushCTEPredicates(op.children[0], predicates, config.log_transfer_steps, {}, &forwarded);
		PushLocalCTEPredicates(*op.children[0], forwarded);
		return;
	}
	for (auto &child : op.children) {
		PushLocalCTEPredicates(*child, forwarded);
	}
}

unique_ptr<LogicalOperator> PredicateTransferOptimizer::OptimizeScope(unique_ptr<LogicalOperator> plan,
                                                                     const std::function<void(const char *)> &log_skip) {
	MaterializedCTELifter lifter(optimizer, optimizer.context, config);
	if (config.enable_materialized_cte_lifting) {
		// Lift optimizer-time-safe LOGICAL_MATERIALIZED_CTE nodes before
		// building the PT graph. Unsafe definitions remain in the plan for
		// DuckDB's runtime Executor.
		plan = lifter.Lift(std::move(plan));
	}
	const char *skip_reason = nullptr;
	bool contains_union_all = false;
	if (config.skip_on_set_operator && HasSetOperator(*plan, contains_union_all)) {
		skip_reason = "set_operator";
	} else if (config.skip_left_deep_join_tree && IsLeftDeepJoinTree(*plan, optimizer.context)) {
		skip_reason = "left_deep_join_tree";
	}
	if (skip_reason) {
		lifter.MaterializeRemaining();
		log_skip(skip_reason);
		return plan;
	}

	if (config.enable_table_protection) {
		if (auto *emgr = dynamic_cast<ExcitationGraphManager *>(graph_manager.get())) {
			emgr->SetProtectedTables(ComputeProtectedTables(*plan));
		}
	}

	if (!graph_manager->Build(*plan, skip_reason, contains_union_all)) {
		lifter.MaterializeRemaining();
		log_skip(skip_reason);
		return plan;
	}
	auto &excitation_manager = static_cast<ExcitationGraphManager &>(*graph_manager);
	PushTransferScanPredicates(*plan, graph_manager->table_operator_manager);
	excitation_manager.IdentifyTopNScans(*plan);
	excitation_manager.ExecuteTransfer(lifter);
	// Admission may have stopped transfer before the producer ran.
	lifter.MaterializeRemaining();
	if (excitation_manager.WholeQueryMemoryFallback()) {
		return plan;
	}

	if (ClientConfig::GetConfig(optimizer.context).enable_profiler || config.log_transfer_steps) {
		cached_debug_info = GetDebugInfo();
	}

	plan = RewriteQueryPlan(std::move(plan));
	// Clear table_operators: RewriteQueryPlan may have replaced LogicalGet
	// nodes, making stored references dangling.
	graph_manager->table_operator_manager.ClearTableOperators();

	return plan;
}

string PredicateTransferOptimizer::GetDebugInfo() const {
	if (!cached_debug_info.empty()) {
		return cached_debug_info;
	}
	if (graph_manager->table_operator_manager.GetAllTableOperators().empty()) {
		return "";
	}
	stringstream ss;
	ss << "tables=" << graph_manager->TablesToString() << "\n";
	ss << "edges=" << graph_manager->EdgesToString() << "\n";
	ss << "transfer_plan=" << graph_manager->TransferPlanToString() << "\n";
	ss << "transfer_steps=(";
	for (auto &step : graph_manager->result_transfer_steps) {
		ss << step.ToString() << "\n";
	}
	ss << ")\n\n";
	return ss.str();
}

//===--------------------------------------------------------------------===//
// Build a LogicalColumnDataGet that replaces a materialized subtree.
// Strips the rowid column and produces columns matching `wanted_bindings`.
//===--------------------------------------------------------------------===//
unique_ptr<LogicalOperator> MakeRuntimeMemoryGet(TableIndex index, const vector<LogicalType> &types,
                                                vector<idx_t> positions, shared_ptr<ColumnDataCollection> rows,
                                                shared_ptr<DynamicTableFilterSet> filters);

static unique_ptr<LogicalOperator> BuildMemoryScan(ExcitationGraphManager &manager, TableScanner &scanner,
                                                   bool owns_materialized_data,
                                                   const vector<ColumnBinding> &wanted_bindings,
                                                   const vector<LogicalType> &wanted_types, TableIndex table_index,
                                                   TableIndex input_table_index, LogicalGet *source,
                                                   const vector<JoinFilterPushdownColumn *> &targets) {
	// A MemoryScan replaces the subtree with a flat ColumnDataGet exposing
	// exactly wanted_bindings/wanted_types. If the source op reports a
	// different number of bindings than types (seen when an upstream pass left
	// a projection_map and types out of sync), the replacement would produce
	// an operator whose GetColumnBindings() disagrees with types and break
	// binding resolution downstream — fall back to passthrough instead.
	if (wanted_bindings.size() != wanted_types.size()) {
		return nullptr;
	}
	const auto &output_bindings = scanner.GetOutputBindings();
	auto rowid_chunk_col = scanner.GetRowIdChunkCol();

	// Build lookup: output_binding → raw collection column index. The rowid is
	// intentionally not exposed to the replacement operator.
	unordered_map<ColumnBinding, idx_t, ColumnBindingHashFunc> binding_to_col;
	for (idx_t i = 0; i < output_bindings.size(); i++) {
		if (i == rowid_chunk_col) {
			continue;
		}
		binding_to_col[output_bindings[i]] = i;
	}

	// Map each wanted binding directly to its position in the raw data.
	vector<idx_t> col_positions;
	for (auto &b : wanted_bindings) {
		auto it = binding_to_col.find(b);
		if (it != binding_to_col.end()) {
			col_positions.push_back(it->second);
		} else {
			return nullptr; // Column not available
		}
	}

	auto *scanner_data = scanner.GetData();
	if (!scanner_data) {
		return nullptr;
	}
	if (source && source->dynamic_filters && !targets.empty()) {
		vector<idx_t> remap;
		for (auto target : targets) {
			auto it = std::find(wanted_bindings.begin(), wanted_bindings.end(), target->probe_column_index);
			if (it == wanted_bindings.end()) {
				return nullptr;
			}
			idx_t idx = it - wanted_bindings.begin();
			if (wanted_types[idx] != target->storage_type ||
			    scanner_data->Types()[col_positions[idx]] != wanted_types[idx]) {
				return nullptr;
			}
			remap.push_back(idx);
		}
		auto rows = manager.RetainMaterializedDataForExecution(scanner.TakeData(), owns_materialized_data);
		auto get = MakeRuntimeMemoryGet(table_index, wanted_types, std::move(col_positions), std::move(rows),
		                                source->dynamic_filters);
		for (idx_t i = 0; i < targets.size(); ++i) {
			targets[i]->probe_column_index = ColumnBinding(table_index, ProjectionIndex(remap[i]));
		}
		return get;
	}
	bool needs_projection = col_positions.size() != scanner_data->Types().size();
	for (idx_t i = 0; !needs_projection && i < col_positions.size(); i++) {
		if (col_positions[i] != i) {
			needs_projection = true;
		}
	}

	if (!needs_projection && scanner_data->Types() == wanted_types) {
		// The common full-width path already has the exact output layout. Hand
		// ownership to the logical scan instead of copying the entire collection
		// during rewrite; this avoids a second table-sized memory peak.
		auto data = scanner.TakeData();
		D_ASSERT(data);
		data = manager.RetainMaterializedDataForExecution(std::move(data), owns_materialized_data);
		optionally_owned_ptr<ColumnDataCollection> owned(std::move(data));
		return make_uniq<LogicalColumnDataGet>(table_index, wanted_types, std::move(owned));
	}

	for (idx_t i = 0; i < col_positions.size(); i++) {
		if (col_positions[i] >= scanner_data->Types().size() ||
		    scanner_data->Types()[col_positions[i]] != wanted_types[i]) {
			return nullptr;
		}
	}

	// Rowid stripping and uncommon column reordering are represented as a
	// logical projection over the same collection. This keeps rewrite
	// allocation bounded instead of copying every row into a second CDC.
	auto input_types = scanner_data->Types();
	auto data = scanner.TakeData();
	D_ASSERT(data);
	data = manager.RetainMaterializedDataForExecution(std::move(data), owns_materialized_data);
	optionally_owned_ptr<ColumnDataCollection> owned(std::move(data));
	auto scan = make_uniq<LogicalColumnDataGet>(input_table_index, std::move(input_types), std::move(owned));
	vector<unique_ptr<Expression>> expressions;
	expressions.reserve(col_positions.size());
	for (idx_t i = 0; i < col_positions.size(); i++) {
		expressions.push_back(make_uniq<BoundColumnRefExpression>(
		    wanted_types[i], ColumnBinding(input_table_index, ProjectionIndex(col_positions[i]))));
	}
	auto projection = make_uniq<LogicalProjection>(table_index, std::move(expressions));
	projection->children.push_back(std::move(scan));
	projection->ResolveOperatorTypes();
	return unique_ptr<LogicalOperator>(std::move(projection));
}

static void InjectDefaultScanFilters(ExcitationGraphManager &manager, unique_ptr<LogicalOperator> &op,
                                     const shared_ptr<RPTFilter> &row_id_filter,
                                     const vector<ScanTransferFilter> *direct_filters) {
	auto *get = ScannerFilterSet::GetPushdownScan(*op);

	if (row_id_filter && get) {
		auto &column_ids = get->GetMutableColumnIds();
		idx_t row_id_col_index = 0;
		bool found = false;
		for (idx_t i = 0; i < column_ids.size(); i++) {
			if (column_ids[i].IsRowIdColumn()) {
				row_id_col_index = i;
				found = true;
				break;
			}
		}
		if (!found) {
			row_id_col_index = column_ids.size();
			// The extra column is only a filter input. Preserve the scan's
			// output so parent projection maps and MARK columns do not move.
			if (get->projection_ids.empty()) {
				for (idx_t i = 0; i < column_ids.size(); i++) {
					get->projection_ids.emplace_back(i);
				}
			}
			column_ids.push_back(ColumnIndex(COLUMN_IDENTIFIER_ROW_ID));
		}
		auto retained_filter = manager.RetainFilterForExecution(row_id_filter);
		get->table_filters.PushFilter(ProjectionIndex(row_id_col_index),
		                              RPTTableFilter::MakeOptional(std::move(retained_filter), LogicalType::ROW_TYPE));
	}

	if (!direct_filters) {
		return;
	}
	op->ResolveOperatorTypes();
	auto output_bindings = op->GetColumnBindings();
	vector<unique_ptr<Expression>> expressions;
	for (auto &df : *direct_filters) {
		if (df.bindings.size() > 1) {
			vector<unique_ptr<Expression>> keys;
			for (const auto &binding : df.bindings) {
				auto it = std::find(output_bindings.begin(), output_bindings.end(), binding);
				if (it == output_bindings.end()) {
					break;
				}
				keys.push_back(make_uniq<BoundColumnRefExpression>(op->types[it - output_bindings.begin()], binding));
			}
			if (keys.size() == df.bindings.size()) {
				expressions.push_back(RPTTableFilter::MakeComposite(manager.RetainFilterForExecution(df.filter),
				                                                    std::move(keys)));
			}
			continue;
		}
		const auto &binding = df.bindings.front();
		auto key_type = get ? ScannerFilterSet::GetPushdownType(*get, binding) : nullptr;
		if (key_type) {
			auto retained_filter = manager.RetainFilterForExecution(df.filter);
			get->table_filters.PushFilter(binding.column_index,
			                              RPTTableFilter::MakeOptional(std::move(retained_filter), *key_type));
			continue;
		}
		// The binding belongs to the subtree's output. Evaluate there instead
		// of treating its column number as a position in an unrelated scan.
		for (idx_t i = 0; i < output_bindings.size(); i++) {
			if (output_bindings[i] == binding) {
				auto retained_filter = manager.RetainFilterForExecution(df.filter);
				auto filter = RPTTableFilter(std::move(retained_filter), op->types[i]).GetFilter();
				BoundColumnRefExpression column(op->types[i], binding);
				expressions.push_back(filter->ToExpression(column));
				break;
			}
		}
	}
	if (!expressions.empty()) {
		auto filter = make_uniq<LogicalFilter>();
		filter->expressions = std::move(expressions);
		filter->children.push_back(std::move(op));
		filter->ResolveOperatorTypes();
		op = std::move(filter);
	}
}

//===--------------------------------------------------------------------===//
// Final query plan rewrite
//===--------------------------------------------------------------------===//

unique_ptr<LogicalOperator> PredicateTransferOptimizer::RewriteQueryPlan(unique_ptr<LogicalOperator> plan) {
	auto &excitation_mgr = static_cast<ExcitationGraphManager &>(*graph_manager);
	reference_set_t<LogicalOperator> updated;
	auto enable_profiler = ClientConfig::GetConfig(optimizer.context).enable_profiler || config.log_transfer_steps;
	ColumnBindingReplacer binding_replacer;

	unordered_map<DynamicTableFilterSet *, vector<JoinFilterPushdownColumn *>> native_probes;
	std::function<unique_ptr<LogicalOperator>(unique_ptr<LogicalOperator>)> inject =
	    [&](unique_ptr<LogicalOperator> op) -> unique_ptr<LogicalOperator> {
		// Only ops that were registered as table-operator roots have a rewrite
		// decision; everything else (joins, top-level projections, etc.) is
		// just a pass-through — recurse into children and return as-is.

		auto table_id = TableOperatorManager::GetScalarTableIndex(*op);
		auto *table_op = excitation_mgr.table_operator_manager.GetTableOperator(table_id);
		if (table_op != op.get()) {
			if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
				auto &join = op->Cast<LogicalComparisonJoin>();
				if (join.filter_pushdown) {
					for (auto &probe : join.filter_pushdown->probe_info) {
						for (auto &column : probe.columns) {
							native_probes[probe.dynamic_filters.get()].push_back(&column);
						}
					}
				}
			}
			for (auto &child : op->children) {
				child = inject(std::move(child));
			}
			return op;
		}

		auto result = excitation_mgr.GetTableResult(table_id, *op);
		switch (result.kind) {
		case TableTransferResult::Kind::Empty:
			if (enable_profiler) {
				fprintf(stderr, "\t[RewriteQueryPlan] table_id=%lu → EmptyResult\n", table_id);
			}
			// The native constructor resolves projection maps before capturing
			// the output layout; cached types can predate column pruning.
			return make_uniq<LogicalEmptyResult>(std::move(op));

		case TableTransferResult::Kind::MemoryScan: {
			auto *get = ScannerFilterSet::GetPushdownScan(*op);
			vector<JoinFilterPushdownColumn *> targets;
			if (get && get->dynamic_filters) {
				auto found = native_probes.find(get->dynamic_filters.get());
				if (found == native_probes.end()) {
					return op;
				}
				targets = found->second;
			}
			// Pending expr filter never baked — the original op still holds
			// the FILTER chain; MemoryScan would strip it.
			if (result.scanner->HasPendingExprFilter()) {
				if (enable_profiler) {
					fprintf(stderr, "\t[RewriteQueryPlan] table_id=%lu → Passthrough\n", table_id);
				}
				return op;
			}
			if (enable_profiler) {
				fprintf(stderr, "\t[RewriteQueryPlan] table_id=%lu → MemoryScan\n", table_id);
			}
			// IMPORTANT: re-resolve types before reading. LogicalFilter (and any
			// op with a projection_map) maps types through projection_map at
			// ResolveTypes time; if an upstream optimizer pass updated
			// projection_map without re-resolving, op->types stays stale and
			// disagrees with op->GetColumnBindings(), which produces a
			// "inequal num bindings/types" failure in ColumnBindingResolver.
			op->ResolveOperatorTypes();
			auto old_bindings = op->GetColumnBindings();
			auto new_table_index = optimizer.binder.GenerateTableIndex();
			auto input_table_index = optimizer.binder.GenerateTableIndex();
			const auto materialized_rows = result.scanner->Count();
			if (auto scan = BuildMemoryScan(excitation_mgr, *result.scanner, result.owns_materialized_data,
			                                old_bindings, op->types, new_table_index, input_table_index, get, targets)) {
				auto new_bindings = scan->GetColumnBindings();
				D_ASSERT(old_bindings.size() == new_bindings.size());
				for (idx_t i = 0; i < old_bindings.size(); i++) {
					binding_replacer.replacement_bindings.emplace_back(old_bindings[i], new_bindings[i]);
				}
				scan->SetEstimatedCardinality(materialized_rows);
				updated.insert(*scan);
				return scan;
			}
			// A wanted binding is missing from the materialized data (seen with
			// late materialization). Never splice a null into the plan — keep
			// the original subtree; it is correct, just without the Bloom rewrite.
			if (enable_profiler) {
				fprintf(stderr, "\t[RewriteQueryPlan] table_id=%lu → MemoryScan FAILED, falling back to Passthrough\n",
				        table_id);
			}
			return op;
		}

		case TableTransferResult::Kind::DefaultScan:
			if (enable_profiler) {
				fprintf(stderr, "\t[RewriteQueryPlan] table_id=%lu → DefaultScan\n", table_id);
			}
			InjectDefaultScanFilters(excitation_mgr, op, result.row_id_filter, result.direct_filters);
			if (result.direct_filters || result.row_id_filter) {
				auto rows = excitation_mgr.FilteredCardinality(table_id);
				if (rows.IsValid() && op->type != LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
					op->SetEstimatedCardinality(rows.GetIndex());
					updated.insert(*op);
				}
			}
			return op;
		}
		return op;
	};

	plan = inject(std::move(plan));
	if (!binding_replacer.replacement_bindings.empty()) {
		binding_replacer.VisitOperator(*plan);
	}
	// The caller pulls empty results up after binding replacement is complete.
	excitation_mgr.ClearMaterializedScanners();
	excitation_mgr.FinalizeMemoryReservationForExecution();
	if (!updated.empty()) {
		OptimizePostTransferJoins(optimizer, *plan, updated, config.log_transfer_steps);
	}
	return plan;
}

} // namespace duckdb
