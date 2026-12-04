#include "predicate_transfer/bound_plan_rewriter.hpp"

#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_statement.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_dependent_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "predicate_transfer/count_domain.hpp"
#include "predicate_transfer/grouped_order_optimizer.hpp"
#include "predicate_transfer/outer_join_preaggregation.hpp"
#include "predicate_transfer/table_operator_manager.hpp"

namespace duckdb {

// A grouped query only observes the set of keys once its aggregate payloads
// are unused. An outer join with a plain table can then only duplicate those keys.
static optional_idx PreservedGroupingInput(LogicalAggregate &aggregate, LogicalOperator &input) {
	if (aggregate.groups.empty() || aggregate.grouping_sets.size() > 1 ||
	    input.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return optional_idx();
	}
	auto &join = input.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::LEFT && join.join_type != JoinType::RIGHT) {
		return optional_idx();
	}
	idx_t keep = join.join_type == JoinType::LEFT ? 0 : 1;
	auto &other = *input.children[1 - keep];
	if (other.type != LogicalOperatorType::LOGICAL_GET) {
		return optional_idx();
	}
	auto &get = other.Cast<LogicalGet>();
	auto table = get.GetTable();
	if (!table || !table->IsDuckTable() || get.table_filters.HasFilters()) {
		return optional_idx();
	}
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    condition.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    condition.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return optional_idx();
		}
	}
	auto kept = input.children[keep]->GetColumnBindings();
	for (auto &group : aggregate.groups) {
		if (group->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return optional_idx();
		}
		auto binding = group->Cast<BoundColumnRefExpression>().Binding();
		if (std::find(kept.begin(), kept.end(), binding) == kept.end()) {
			return optional_idx();
		}
	}
	return keep;
}

static bool HasUnusedGroupPayload(LogicalMaterializedCTE &cte) {
	auto &producer = *cte.children[0];
	if (producer.type != LogicalOperatorType::LOGICAL_PROJECTION) {
		return false;
	}
	auto *input = producer.children[0].get();
	if (input->type == LogicalOperatorType::LOGICAL_WINDOW) {
		input = input->children[0].get();
	}
	if (input->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &aggregate = input->Cast<LogicalAggregate>();
	// If every reference to the DISTINCT aggregates is dead, let DuckDB
	// prune them before it constructs separate aggregate CTEs for their inputs.
	vector<ProjectionIndex> payload;
	for (idx_t i = 0; i < producer.expressions.size(); i++) {
		bool uses_distinct = false;
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(*producer.expressions[i], [&](auto &ref) {
			auto binding = ref.Binding();
			if (binding.table_index == aggregate.aggregate_index &&
			    binding.column_index < aggregate.expressions.size()) {
				uses_distinct |=
				    aggregate.expressions[binding.column_index]->template Cast<BoundAggregateExpression>().IsDistinct();
			}
		});
		if (uses_distinct) {
			payload.emplace_back(i);
		}
	}
	if (payload.empty()) {
		return false;
	}
	column_binding_set_t payload_bindings, used;
	// Reading an alias in a later projection only matters if a consumer
	// reads that projection output. Predicates and join keys are always live.
	column_binding_map_t<vector<ColumnBinding>> inputs;
	unordered_map<idx_t, vector<ColumnBinding>> producers;
	auto &continuation = *cte.children[1];
	for (auto &output : continuation.GetColumnBindings()) {
		used.insert(output);
	}
	std::function<void(LogicalOperator &)> collect = [&](LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			auto &nested = op.Cast<LogicalMaterializedCTE>();
			producers.emplace(nested.table_index.index, nested.children[0]->GetColumnBindings());
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &scan = op.Cast<LogicalCTERef>();
			if (scan.cte_index == cte.table_index) {
				for (auto col : payload) {
					payload_bindings.emplace(scan.table_index, col);
				}
			} else {
				auto it = producers.find(scan.cte_index.index);
				if (it != producers.end()) {
					auto output = scan.GetColumnBindings();
					if (output.size() == it->second.size()) {
						for (idx_t i = 0; i < output.size(); ++i) {
							inputs[output[i]].push_back(it->second[i]);
						}
					}
				}
			}
		}
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			auto output = op.GetColumnBindings();
			for (idx_t i = 0; i < output.size(); ++i) {
				ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
				    *op.expressions[i], [&](auto &ref) { inputs[output[i]].push_back(ref.Binding()); });
			}
		} else {
			LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
				ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
				    **expr, [&](auto &ref) { used.insert(ref.Binding()); });
			});
		}
		for (auto &child : op.children) {
			collect(*child);
		}
	};
	collect(continuation);
	vector<ColumnBinding> pending(used.begin(), used.end());
	while (!pending.empty()) {
		auto column = pending.back();
		pending.pop_back();
		auto it = inputs.find(column);
		if (it == inputs.end()) {
			continue;
		}
		for (auto input : it->second) {
			if (used.insert(input).second) {
				pending.push_back(input);
			}
		}
	}
	return std::none_of(payload_bindings.begin(), payload_bindings.end(), [&](auto key) { return used.count(key); });
}

static bool HasUnusedGroupCTE(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
	    HasUnusedGroupPayload(op.Cast<LogicalMaterializedCTE>())) {
		return true;
	}
	return std::any_of(op.children.begin(), op.children.end(), [](auto &child) { return HasUnusedGroupCTE(*child); });
}

static void PruneGroupJoins(LogicalOperator &op) {
	for (auto &child : op.children) {
		PruneGroupJoins(*child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || !op.expressions.empty()) {
		return;
	}
	auto &aggregate = op.Cast<LogicalAggregate>();
	auto &input = op.children[0];
	for (auto keep = PreservedGroupingInput(aggregate, *input); keep.IsValid();
	     keep = PreservedGroupingInput(aggregate, *input)) {
		auto child = std::move(input->children[keep.GetIndex()]);
		input = std::move(child);
	}
}

static bool IsReadOnlyGroupPlan(const LogicalOperator &op, bool allow_mark = false) {
	if (op.type == LogicalOperatorType::LOGICAL_EXPLAIN && op.children.size() == 1) {
		return IsReadOnlyGroupPlan(*op.children[0], allow_mark);
	}
	if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN &&
	    (!allow_mark || op.Cast<LogicalDependentJoin>().join_type != JoinType::MARK)) {
		return false;
	}
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE || op.type == LogicalOperatorType::LOGICAL_COPY_TO_FILE ||
	    op.type == LogicalOperatorType::LOGICAL_COPY_DATABASE || op.type == LogicalOperatorType::LOGICAL_SECURE_VIEW ||
	    op.type >= LogicalOperatorType::LOGICAL_INSERT) {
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

static void PregroupIndependentDefinitions(PlannerExtensionInput &input, LogicalOperator &op) {
	// The caller has already checked the whole statement for side effects and volatile expressions.
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && IsReadOnlyGroupPlan(*op.children[0])) {
		PreaggregateOuterJoins(input, op.children[0]);
		PregroupIndependentDefinitions(input, *op.children[1]);
		return;
	}
	for (auto &child : op.children) {
		PregroupIndependentDefinitions(input, *child);
	}
}

// Rows rejected by COUNT(DISTINCT x) FILTER still establish a group, but
// none of their x values contribute. Deduplicate one NULL for those rows.
static void MaskFilteredCountKey(LogicalOperator &op) {
	for (auto &child : op.children) {
		MaskFilteredCountKey(*child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}
	auto &group = op.Cast<LogicalAggregate>();
	for (auto &expr : group.expressions) {
		auto &aggregate = expr->Cast<BoundAggregateExpression>();
		auto *column = GetDistinctCountColumn(aggregate);
		if (!column || aggregate.GetOrderBys()) {
			continue;
		}
		auto &args = aggregate.GetChildrenMutable();
		if (UniqueNonNullJoinKey(*group.children[0], column->Binding())) {
			aggregate.GetAggregateTypeMutable() = AggregateType::NON_DISTINCT;
			continue;
		}
		auto &filter = aggregate.GetFilterMutable();
		if (group.expressions.size() != 1 || group.groups.empty() || !filter ||
		    !args[0]->GetReturnType().IsIntegral() || filter->IsVolatile() || filter->HasSubquery() ||
		    filter->HasParameter()) {
			continue;
		}
		auto missing = make_uniq<BoundConstantExpression>(Value(args[0]->GetReturnType()));
		args[0] = make_uniq<BoundCaseExpression>(std::move(filter), std::move(args[0]), std::move(missing));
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
		    input.context, QualifiedName(system.GetName(), Identifier::DefaultSchema(), name),
		    OnEntryNotFound::RETURN_NULL);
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

// A correlated IN in an outer join condition is flattened after binding.
// Limit the preserved input first so that rejected rows never reach the
// blockwise join. Only commute comparisons across a non-throwing membership test.
static bool IsPlainMembershipInput(const LogicalOperator &node) {
	if (node.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = node.Cast<LogicalGet>();
		return get.GetTable() && get.function.GetName() == "seq_scan";
	}
	if (node.type != LogicalOperatorType::LOGICAL_PROJECTION && node.type != LogicalOperatorType::LOGICAL_FILTER) {
		return false;
	}
	for (auto &expr : node.expressions) {
		if (expr->HasSubquery() || expr->IsVolatile() || expr->CanThrow()) {
			return false;
		}
	}
	return IsPlainMembershipInput(*node.children[0]);
}

static void RestrictOuterMembershipInput(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_SECURE_VIEW || op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
	    op.type >= LogicalOperatorType::LOGICAL_INSERT) {
		return;
	}
	for (auto &child : op.children) {
		RestrictOuterMembershipInput(*child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_FILTER || op.expressions.size() != 1 ||
	    op.children[0]->type != LogicalOperatorType::LOGICAL_ANY_JOIN) {
		return;
	}
	auto &join = op.children[0]->Cast<LogicalAnyJoin>();
	if (join.join_type != JoinType::LEFT || join.condition->GetExpressionClass() != ExpressionClass::BOUND_SUBQUERY ||
	    !IsPlainMembershipInput(*join.children[1])) {
		return;
	}
	auto &membership = join.condition->Cast<BoundSubqueryExpression>();
	if (membership.GetSubqueryType() != SubqueryType::ANY ||
	    membership.ComparisonType() != ExpressionType::COMPARE_EQUAL || membership.GetChildren().size() != 1 ||
	    membership.GetChildren()[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    membership.GetChildTargets().size() != 1 || membership.GetChildTypes() != membership.GetChildTargets() ||
	    membership.GetChildren()[0]->GetReturnType() != membership.GetChildTargets()[0] ||
	    !membership.Subquery().plan || !IsPlainMembershipInput(*membership.Subquery().plan)) {
		return;
	}
	auto &predicate = *op.expressions[0];
	if (!BoundComparisonExpression::IsComparison(predicate) || predicate.CanThrow() || predicate.IsVolatile()) {
		return;
	}
	auto &cmp = predicate.Cast<BoundFunctionExpression>();
	auto &lhs = BoundComparisonExpression::Left(cmp);
	auto &bound = BoundComparisonExpression::Right(cmp);
	if (lhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF || lhs.Cast<BoundColumnRefExpression>().Depth() ||
	    !bound.IsFoldable() || bound.HasSubquery() || bound.HasParameter()) {
		return;
	}
	auto bindings = join.children[0]->GetColumnBindings();
	if (std::find(bindings.begin(), bindings.end(), lhs.Cast<BoundColumnRefExpression>().Binding()) == bindings.end()) {
		return;
	}
	auto filter = make_uniq<LogicalFilter>(predicate.Copy());
	filter->children.push_back(std::move(join.children[0]));
	join.children[0] = std::move(filter);
}

// (A x B) SEMI JOIN C on both keys can join through the distinct pairs in C.
// Each qualifying A/B pair occurs once per original pair, even if C has duplicates.
void FactorMembershipProducts(ClientContext &context, unique_ptr<LogicalOperator> &op) {
	if (op->type >= LogicalOperatorType::LOGICAL_INSERT || op->type == LogicalOperatorType::LOGICAL_SECURE_VIEW ||
	    op->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return;
	}
	for (auto &child : op->children) {
		FactorMembershipProducts(context, child);
	}
	if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &semi = op->Cast<LogicalComparisonJoin>();
	if ((semi.join_type != JoinType::SEMI && semi.join_type != JoinType::RIGHT_SEMI) || semi.conditions.size() != 2) {
		return;
	}
	const bool reversed = semi.join_type == JoinType::RIGHT_SEMI;
	auto &kept = semi.children[reversed ? 1 : 0];
	auto &membership = semi.children[reversed ? 0 : 1];
	if (kept->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return;
	}
	auto &product = *kept;
	auto left = product.children[0]->GetColumnBindings();
	auto right = product.children[1]->GetColumnBindings();
	auto pairs = membership->GetColumnBindings();
	if (pairs.size() != 2 || static_cast<double>(product.children[0]->EstimateCardinality(context)) *
	                                 double(product.children[1]->EstimateCardinality(context)) <=
	                             double(membership->EstimateCardinality(context))) {
		return;
	}
	JoinCondition *from_left = nullptr, *from_right = nullptr;
	vector<unique_ptr<Expression>> keys;
	for (auto &cond : semi.conditions) {
		if (!cond.IsComparison() ||
		    (cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		     cond.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) ||
		    cond.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    cond.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return;
		}
		auto &probe = (reversed ? cond.GetRHS() : cond.GetLHS()).Cast<BoundColumnRefExpression>();
		auto &key = (reversed ? cond.GetLHS() : cond.GetRHS()).Cast<BoundColumnRefExpression>();
		if (probe.Depth() || key.Depth() || !key.GetReturnType().IsIntegral() ||
		    probe.GetReturnType() != key.GetReturnType() ||
		    std::find(pairs.begin(), pairs.end(), key.Binding()) == pairs.end() ||
		    (!keys.empty() && keys[0]->Equals(key))) {
			return;
		}
		if (std::find(left.begin(), left.end(), probe.Binding()) != left.end()) {
			from_left = &cond;
		} else if (std::find(right.begin(), right.end(), probe.Binding()) != right.end()) {
			from_right = &cond;
		}
		keys.push_back(key.Copy());
	}
	if (!from_left || !from_right) {
		return;
	}
	if (reversed) {
		from_left->Swap();
		from_right->Swap();
	}
	auto distinct = make_uniq<LogicalDistinct>(std::move(keys), DistinctType::DISTINCT);
	distinct->children.push_back(std::move(membership));
	auto link = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	link->conditions.emplace_back(from_right->GetRHS().Copy(), from_right->GetLHS().Copy(),
	                              from_right->GetComparisonType());
	link->children.push_back(std::move(distinct));
	link->children.push_back(std::move(product.children[1]));
	auto result = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	result->conditions.push_back(std::move(*from_left));
	result->children.push_back(std::move(product.children[0]));
	result->children.push_back(std::move(link));
	for (idx_t i = 0; i < right.size(); ++i) {
		result->right_projection_map.emplace_back(pairs.size() + i);
	}
	if (semi.has_estimated_cardinality) {
		result->SetEstimatedCardinality(semi.estimated_cardinality);
	}
	result->ResolveOperatorTypes();
	op = LogicalJoin::PromoteJoinSide(std::move(result),
	                                  std::move(reversed ? semi.right_projection_map : semi.left_projection_map));
}

// Before decorrelation, a subquery can still refer to columns in its parent.
// DuckDB's unused-column pass expects those dependencies to be explicit.
static bool HasBoundSubquery(LogicalOperator &op) {
	bool found = false;
	LogicalOperatorVisitor::EnumerateExpressions(
	    op, [&](unique_ptr<Expression> *expr) { found |= (*expr)->HasSubquery(); });
	return found ||
	       std::any_of(op.children.begin(), op.children.end(), [](auto &child) { return HasBoundSubquery(*child); });
}

static void PruneUnusedGroupInputs(PlannerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	// Restrict the early pass to SELECT continuations with a materialized CTE.
	auto *root = plan.get();
	while (root->children.size() == 1 &&
	       (root->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	        root->type == LogicalOperatorType::LOGICAL_ORDER_BY || root->type == LogicalOperatorType::LOGICAL_LIMIT)) {
		root = root->children[0].get();
	}
	if (root->type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	    Optimizer::OptimizerDisabled(input.context, OptimizerType::UNUSED_COLUMNS) ||
	    Optimizer::OptimizerDisabled(input.context, OptimizerType::JOIN_ELIMINATION)) {
		return;
	}
	if (!HasUnusedGroupCTE(*plan) || plan->HasVolatileExpressions() || HasBoundSubquery(*plan)) {
		return;
	}
	Optimizer optimizer(input.binder, input.context);
	RemoveUnusedColumns unused(optimizer);
	unused.VisitOperator(plan);
	PruneGroupJoins(*plan);
}

// General relational rewrites that do not require the SSPT graph or its filters.
// These rules need the original bound operators, before DuckDB optimizes them.
static void RewriteBoundPlan(PlannerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	const bool filter_pushdown = !Optimizer::OptimizerDisabled(input.context, OptimizerType::FILTER_PUSHDOWN);
	if (filter_pushdown &&
	    (plan->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	     plan->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	     plan->type == LogicalOperatorType::LOGICAL_ORDER_BY || plan->type == LogicalOperatorType::LOGICAL_LIMIT)) {
		RestrictOuterMembershipInput(*plan);
	}
	if (!IsReadOnlyGroupPlan(*plan)) {
		if (plan->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && !plan->HasSideEffects() &&
		    !plan->HasVolatileExpressions() &&
		    !Optimizer::OptimizerDisabled(input.context, OptimizerType::DISTINCT_AGGREGATE_REWRITE)) {
			PregroupIndependentDefinitions(input, *plan);
		}

		// Regular bound-plan rewrites assume decorrelation has already run.
		if (filter_pushdown && IsReadOnlyGroupPlan(*plan, true) && !plan->HasSideEffects() &&
		    !plan->HasVolatileExpressions()) {
			RestrictListMembershipInputs(input.context, *plan);
		}
		return;
	}
	// Prune unused CTE payloads before preaggregation introduces partial states for them.
	PruneUnusedGroupInputs(input, plan);
	if (filter_pushdown) {
		PropagateDistinctCountBounds(*plan);
	}
	Value rewrite_keys;
	if (!Optimizer::OptimizerDisabled(input.context, OptimizerType::JOIN_ORDER) &&
	    input.context.TryGetCurrentSetting("bloom_alternative_key_hash_join", rewrite_keys) &&
	    rewrite_keys.GetValue<bool>()) {
		RewriteAlternativeKeyJoins(input, plan);
	}
	OptimizeGroupedOrder(input.context, *plan);
	if (!Optimizer::OptimizerDisabled(input.context, OptimizerType::DISTINCT_AGGREGATE_REWRITE)) {
		if (!plan->HasSideEffects() && !plan->HasVolatileExpressions()) {
			PreaggregateOuterJoins(input, plan);
		}
		MaskFilteredCountKey(*plan);
	}
}

void RewriteBloomBoundStatement(PlannerExtensionInput &input, BoundStatement &statement) {
	auto &plan = statement.plan;
	if (!plan) {
		return;
	}
	Value enabled;
	if (!Settings::Get<EnableOptimizerSetting>(input.context) ||
	    Optimizer::OptimizerDisabled(input.context, OptimizerType::EXTENSION) ||
	    (input.context.TryGetCurrentSetting("enable_bloom", enabled) && !enabled.GetValue<bool>())) {
		return;
	}
	RewriteBoundPlan(input, plan);
}

} // namespace duckdb
