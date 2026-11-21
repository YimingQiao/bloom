#include "predicate_transfer/cte_filter_pushdown.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "predicate_transfer/join_graph/filter_target.hpp"
#include "predicate_transfer/join_graph/key_column.hpp"
#include "predicate_transfer/table_operator_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/expression_iterator.hpp"

#include "duckdb/planner/operator/logical_materialized_cte.hpp"

namespace duckdb {

bool TableOperatorManager::IsPrimaryKeyColumn(LogicalGet &get, ColumnBinding binding) {
	auto table = get.GetTable();
	auto col = binding.column_index.GetIndex();
	if (!table || !table->IsDuckTable() || !table->GetPrimaryKey() || binding.table_index != get.table_index ||
	    col >= get.GetColumnIds().size() || get.GetColumnIds()[col].IsVirtualColumn() ||
	    get.GetColumnIds()[col].IsPushdownExtract()) {
		return false;
	}
	auto keys = table->GetPrimaryKey()->Cast<UniqueConstraint>().GetLogicalIndexes(table->GetColumns());
	return keys.size() == 1 && get.GetColumnIds()[col].GetPrimaryIndex() == keys[0].index;
}

bool TableOperatorManager::IsPrimaryLookup(LogicalOperator &input, ColumnBinding key, bool allow_filtered) {
	if (input.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &p = input.Cast<LogicalProjection>();
		if (key.table_index != p.table_index || key.column_index.GetIndex() >= p.expressions.size()) {
			return false;
		}
		for (auto &expr : p.expressions) {
			if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF || expr->Cast<BoundColumnRefExpression>().Depth()) {
				return false;
			}
		}
		return IsPrimaryLookup(*input.children[0], p.GetExpression(key).Cast<BoundColumnRefExpression>().Binding(), allow_filtered);
	}
	if (input.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &scan = input.Cast<LogicalGet>();
	if (scan.function.GetName() != "seq_scan" || (!allow_filtered && scan.table_filters.HasFilters()) ||
	    !TableOperatorManager::IsPrimaryKeyColumn(scan, key)) {
		return false;
	}
	auto &column = scan.GetColumnIds()[key.column_index];
	return !column.HasChildren() && !column.HasType();
}

const char *OptimizerExecutionUnsafeReason(const LogicalOperator &op, ClientContext &context) {
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN ||
	    op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		bool has_equality = false;
		idx_t range_count = 0;
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison()) {
				continue;
			}
			auto comparison = condition.GetComparisonType();
			if (comparison == ExpressionType::COMPARE_EQUAL ||
			    comparison == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
				has_equality = true;
			} else if (comparison == ExpressionType::COMPARE_LESSTHAN ||
			           comparison == ExpressionType::COMPARE_GREATERTHAN ||
			           comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO ||
			           comparison == ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
				range_count++;
			}
		}

		// A pure range comparison can become PIECEWISE_MERGE_JOIN / IE_JOIN.
		// With prefer_range_joins enabled, a mixed join with at least two range
		// keys can become IE_JOIN as well. Their materialization tasks always
		// look up the active query Executor, even with one scheduler thread.
		bool prefers_iejoin = range_count >= 2 && Settings::Get<PreferRangeJoinsSetting>(context);
		if (range_count > 0 && (!has_equality || prefers_iejoin)) {
			return "logical_range_join_may_require_active_executor";
		}

		auto thread_count = TaskScheduler::GetScheduler(context).NumberOfThreads();
		if (has_equality && (thread_count > 1 || context.config.verify_parallelism)) {
			// Equality comparisons normally become PhysicalHashJoin. Its
			// runtime build count can trigger parallel finalize regardless of
			// the optimizer's cardinality estimate.
			return "logical_hash_join_may_require_active_executor";
		}
	}

	for (auto &child : op.children) {
		if (auto reason = OptimizerExecutionUnsafeReason(*child, context)) {
			return reason;
		}
	}
	return nullptr;
}

LogicalMaterializedCTE *TableOperatorManager::GetCTE(TableIndex index) const {
	auto it = cte_definitions.find(index);
	return it == cte_definitions.end() ? nullptr : it->second;
}

const char *TableOperatorManager::Build(LogicalOperator &plan) {
	excluded_input_reason = nullptr;
	contains_join_set_.clear();
	CollectJoins(plan);
	CollectTableOperators(plan);
	return excluded_input_reason;
}

LogicalOperator *TableOperatorManager::GetTableOperator(idx_t table_idx) {
	auto itr = table_operators.find(table_idx);
	if (itr == table_operators.end()) {
		return nullptr;
	}

	return &itr->second.get();
}

const LogicalOperator *TableOperatorManager::GetTableOperator(idx_t table_idx) const {
	auto itr = table_operators.find(table_idx);
	if (itr == table_operators.end()) {
		return nullptr;
	}

	return &itr->second.get();
}

ColumnBinding TableOperatorManager::GetRenaming(ColumnBinding binding) {
	auto itr = rename_col_bindings.find(binding);
	while (itr != rename_col_bindings.end()) {
		binding = itr->second;
		itr = rename_col_bindings.find(binding);
	}
	return binding;
}

static bool DependsOnRuntimeCTE(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		return true;
	}
	for (const auto &child : op.children) {
		if (DependsOnRuntimeCTE(*child)) {
			return true;
		}
	}
	return false;
}

string TableOperatorManager::GetTableName(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		return "CTE_SCAN";
	}
	string ret;
	auto params = op.ParamsToString();

	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		if (params.contains("Table")) {
			ret = params.at("Table");
		} else {
			ret = "Unknown";
		}
		return ret;
	}

	if (op.type == LogicalOperatorType::LOGICAL_CHUNK_GET) {
		return "MemoryScan";
	}

	if (params.contains("Table")) {
		ret = params.at("Table");
	} else if (op.children.size() != 1) {
		ret = "Unknown";
	} else {
		ret = GetTableName(*op.children[0]);
	}

	return ret;
}

string TableOperatorManager::GetColumnName(const ColumnBinding &binding) {
	auto op = GetTableOperator(binding.table_index.index);

	// If the table operator was wrapped in a filter, unwrap it to find the base table names
	while (op && op->type == LogicalOperatorType::LOGICAL_FILTER && !op->children.empty()) {
		op = op->children[0].get();
	}

	if (op && op->type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op->Cast<LogicalGet>();
		if (binding.column_index < get.GetColumnIds().size()) {
			auto &col_idx = get.GetColumnIds()[binding.column_index];
			if (col_idx.IsRowIdColumn()) {
				return "rowid";
			}
			if (col_idx.HasPrimaryIndex()) {
				auto idx = col_idx.GetPrimaryIndex();
				if (idx < get.names.size()) {
					return get.names[idx].GetIdentifierName();
				}
			} else {
				return col_idx.GetFieldName();
			}
		}
	}

	return "unknown_column_" + std::to_string(binding.column_index);
}

idx_t TableOperatorManager::GetScalarTableIndex(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_DELIM_GET:
	case LogicalOperatorType::LOGICAL_CTE_REF:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT: {
		return op.GetTableIndex()[0].index;
	}
	case LogicalOperatorType::LOGICAL_FILTER: {
		return GetScalarTableIndex(*op.children[0]);
	}
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		return op.GetTableIndex()[1].index;
	}
	default: {
		// For joins folded into a FILTER (e.g. MARK JOIN for IN),
		// traverse the left child to find the base table index
		if (op.children.empty()) {
			return std::numeric_limits<idx_t>::max();
		}
		return GetScalarTableIndex(*op.children[0]);
	}
	}
}

void TableOperatorManager::AddTableOperator(LogicalOperator &op) {
	if (auto reason = OptimizerExecutionUnsafeReason(op, context)) {
		excluded_input_reason = reason;
		return;
	}
	op.estimated_cardinality = op.EstimateCardinality(context);
	table_dfs_order.push_back(op);

	idx_t table_idx = GetScalarTableIndex(op);
	if (table_idx != std::numeric_limits<idx_t>::max() && table_operators.find(table_idx) == table_operators.end()) {
		table_operators.emplace(table_idx, op);
		if (DependsOnRuntimeCTE(op)) {
			runtime_cte_inputs.insert(table_idx);
		}
	}
}

//===--------------------------------------------------------------------===//
// Two-pass extraction
//===--------------------------------------------------------------------===//
//
// Conceptual model: PT cuts the plan tree at every inner equi-join boundary.
// The children of those joins are exactly the table operators; everything
// between joins (FILTER, PROJECTION, AGG, CROSS_PRODUCT, MARK JOIN, …) is
// just *part of* the table operator subtree on that side.
//
//   Pass 1 — CollectJoins: walk the tree, collect inner equi-joins into
//     join_operators, and mark every operator whose subtree contains at
//     least one inner equi-join in contains_join_set_.
//
//   Pass 2 — CollectTableOperators: any subtree NOT in contains_join_set_
//     becomes a table operator (admitted at its root). When descending
//     through contains_join_set_ operators, record PROJECTION/AGG renames
//     so upstream join conditions can resolve through to the admitted
//     subtree's table_index.
//
// Operators that are opaque to the outer scope (RECURSIVE_CTE, WINDOW,
// UNION/EXCEPT/INTERSECT) are NOT recursed into in pass 1 — joins inside
// them are private to that subtree and irrelevant to the outer join graph.
// In pass 2 they fall into the "no inner equi-join below" branch and get
// admitted as a single table operator each.

bool TableOperatorManager::HasTransferCondition(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
		auto &join = op.Cast<LogicalAnyJoin>();
		return (join.join_type == JoinType::INNER || join.join_type == JoinType::LEFT || join.join_type == JoinType::RIGHT) &&
		       join.condition->GetExpressionType() == ExpressionType::CONJUNCTION_OR;
	}
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op.type != LogicalOperatorType::LOGICAL_DELIM_JOIN) {
		return false;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	switch (join.join_type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::RIGHT:
	case JoinType::SEMI:
	case JoinType::RIGHT_SEMI:
		break;
	default:
		return false;
	}
	const bool allow_null_safe = join.join_type == JoinType::LEFT || join.join_type == JoinType::RIGHT ||
	                             (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	                              join.join_type == JoinType::INNER &&
	                              (predicate_transfer_graph::IsGroupedInput(*op.children[0]) ||
	                               predicate_transfer_graph::IsGroupedInput(*op.children[1])));
	return std::any_of(join.conditions.begin(), join.conditions.end(), [&](const JoinCondition &jc) {
		return jc.IsComparison() && (jc.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
		       (allow_null_safe && jc.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM)) &&
		       jc.GetLHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
		       jc.GetRHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
	});
}

bool TableOperatorManager::CollectJoins(LogicalOperator &op) {
	// Its input is correlated with the current row. Keep the entire subtree in the native plan.
	if (IsRuntimeUnnest(op)) {
		contains_join_set_.insert(&op);
		return true;
	}
	if (contains_join_set_.count(&op)) {
		return true;
	}
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		cte_definitions.emplace(cte.table_index, &cte);
		CollectJoins(*op.children[0]);
		CollectJoins(*op.children[1]);
		contains_join_set_.insert(&op);
		return true;
	}
	// A runtime reference is a receiver identified by its own table index.
	// Descend past HAVING and other wrappers to register that reference.
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		return true;
	}
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return false;
	}
	// Opaque value-producing subtrees (WINDOW / UNION / EXCEPT / INTERSECT)
	// cannot be admitted as table operators: their column bindings span
	// multiple table_indices (passthrough child bindings + the opaque op's
	// own table_index), and BuildMemoryScan in the rewrite phase collapses
	// everything to a single table_index, losing passthrough bindings. Joins
	// above the opaque op that reference passthrough bindings would then fail
	// to resolve (e.g. q44's outer i_item_sk = item_sk where item_sk is a
	// store_sales binding passed through a WINDOW).
	//
	// We must therefore force pass 2 to descend through the opaque op AND
	// through any wrapping FILTER/etc. above it, all the way to deeper inner
	// GETs which can be admitted as their own table operators. To do this we
	// mark the opaque op (and recursively, every ancestor) with
	// contains_join_set_ by returning true upward — even though there's no
	// real inner equi-join "boundary" at this level. We also collect any
	// real inner joins inside the opaque subtree as part of the global join
	// graph, since those joins may carry edges that PT can use.
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_UNNEST:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT: {
		for (auto &child : op.children) {
			CollectJoins(*child);
		}
		contains_join_set_.insert(&op);
		return true; // force pass 2 to descend through us
	}
	default:
		break;
	}

	// LOGICAL_DELIM_GET is a *descent boundary*, not a join. The cardinality
	// oracle cannot execute a subtree containing a DELIM_GET descendant
	// standalone — PhysicalColumnDataScan(DELIM_SCAN) requires its parent
	// PhysicalDelimJoin to register a delim_join_dependency, and that parent
	// is not part of the copied subtree. So we must descend down to the
	// DELIM_GET itself and admit it as its own table operator (matching the
	// historical behavior of the old extractor). Returning true here marks
	// every ancestor as needing descent in pass 2.
	if (op.type == LogicalOperatorType::LOGICAL_DELIM_GET) {
		return true;
	}

	// DuckDB fetches the payload of a late-materialized scan using row IDs
	// from the build. Before that build executes, SSPT would scan its whole
	// input and could replace the dynamic row-ID lookup with a memory scan.
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto *probe = op.children[0].get();
		while (probe->type == LogicalOperatorType::LOGICAL_PROJECTION ||
		       probe->type == LogicalOperatorType::LOGICAL_FILTER) {
			probe = probe->children.front().get();
		}
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (probe->type == LogicalOperatorType::LOGICAL_GET && join.filter_pushdown) {
			auto &get = probe->Cast<LogicalGet>();
			for (auto &filter : join.filter_pushdown->probe_info) {
				for (auto &column : filter.columns) {
					auto binding = column.probe_column_index;
					if (binding.table_index == get.table_index &&
					    binding.column_index.GetIndex() < get.GetColumnIds().size() &&
					    get.GetColumnIds()[binding.column_index].IsRowIdColumn()) {
						contains_join_set_.insert(probe);
					}
				}
			}
		}
	}
	// A join over runtime CTE scans cannot be executed as a single table
	// operator. Its individual consumers remain SSPT receivers even when
	// the join uses null-safe group-key equality.
	bool subtree_has_boundary = op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	                            (op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER || DependsOnRuntimeCTE(op));
	// An arbitrary inner join has no transferable equality of its own. Expose
	// its inputs so outer equalities can restrict them before the nested loop.
	subtree_has_boundary |= op.type == LogicalOperatorType::LOGICAL_ANY_JOIN &&
	                        op.Cast<LogicalAnyJoin>().join_type == JoinType::INNER;
	if (HasTransferCondition(op)) {
		join_operators.push_back(op);
		subtree_has_boundary = true;
	}
	for (auto &child : op.children) {
		if (CollectJoins(*child)) {
			subtree_has_boundary = true;
		}
	}
	if (subtree_has_boundary) {
		contains_join_set_.insert(&op);
	}
	// A grouped aggregate is transparent for its group keys. Do not let a
	// FILTER above it hide the underlying input behind the aggregate index.
	return subtree_has_boundary || (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
	                                !op.Cast<LogicalAggregate>().groups.empty());
}

void TableOperatorManager::RecordRenameOneLevel(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto old_refs = op.GetColumnBindings();
		for (size_t i = 0; i < op.expressions.size(); i++) {
			auto ref = predicate_transfer_graph::FindKeyColumn(*op.expressions[i]);
			if (ref) {
				rename_col_bindings.emplace(old_refs[i], ref->Binding());
			}
		}
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &agg = op.Cast<LogicalAggregate>();
		if (agg.groups.empty()) {
			return;
		}
		auto old_refs = agg.GetColumnBindings();
		for (size_t i = 0; i < agg.groups.size(); i++) {
			if (predicate_transfer_graph::IsInputGroupKey(agg, ProjectionIndex(i)) &&
			    agg.groups[i]->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
				auto &col_ref = agg.groups[i]->Cast<BoundColumnRefExpression>();
				rename_col_bindings.insert({old_refs[i], col_ref.Binding()});
			}
		}
	}
}

//! Operators that are *transparent* — never admit them as table operator
//! roots, always record renames (if applicable) and recurse into children.
//! These are pass-through wrappers from PT's perspective: their column
//! bindings rename underlying columns, and the BF data / filter injection
//! must operate on the underlying GET's column types, not on the wrapper's
//! decompressed/aggregated types. (This matches the historical behavior of
//! the old extractor: PROJECTION and grouped AGG were never table operator
//! roots — they only contributed to rename_col_bindings.)
static bool IsTransparentForTableOp(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		return true;
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &agg = op.Cast<LogicalAggregate>();
		return !agg.groups.empty();
	}
	return false;
}

void TableOperatorManager::CollectTableOperators(LogicalOperator &op, bool has_join_above) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		CollectTableOperators(*op.children[0]);
		CollectTableOperators(*op.children[1], has_join_above);
		return;
	}
	// Expose joins inside row-limited CTE inputs. Edge extraction protects
	// their inputs from predicates originating above the limit.
	if ((op.type == LogicalOperatorType::LOGICAL_LIMIT || op.type == LogicalOperatorType::LOGICAL_TOP_N) &&
	    DependsOnRuntimeCTE(op)) {
		CollectTableOperators(*op.children[0], false);
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return;
	}
	// DELIM_GET cannot be executed standalone via the cardinality oracle —
	// PhysicalColumnDataScan(DELIM_SCAN) requires its parent PhysicalDelimJoin
	// to register a delim_join_dependency. Skip it entirely. The correlated
	// subquery's delim side carries no useful filter information for PT.
	if (op.type == LogicalOperatorType::LOGICAL_DELIM_GET) {
		return;
	}
	// Transparent wrappers (PROJECTION, grouped AGG): never admit as a table
	// operator root. Record their renames so upstream join conditions can
	// resolve through to the deeper subtree's bindings, then descend.
	if (IsTransparentForTableOp(op)) {
		RecordRenameOneLevel(op);
		for (auto &child : op.children) {
			CollectTableOperators(*child, has_join_above || op.children.size() > 1);
		}
		return;
	}
	// Opaque value-producing operators (WINDOW / UNION / EXCEPT / INTERSECT):
	// recurse through them without admitting them as a table operator. We
	// cannot admit them — see the matching comment in CollectJoins. Pass 1
	// has already inserted them into contains_join_set_ to force descent
	// through any wrapping FILTER above them; we still need this explicit
	// case here in case the opaque op is the root of the subtree we're
	// visiting.
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_UNNEST:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
		for (auto &child : op.children) {
			CollectTableOperators(*child, has_join_above || op.children.size() > 1);
		}
		return;
	default:
		break;
	}
	if (!contains_join_set_.count(&op)) {
		if (has_join_above && op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			auto &join = op.Cast<LogicalComparisonJoin>();
			if ((join.join_type == JoinType::LEFT || join.join_type == JoinType::RIGHT) &&
			    OptimizerExecutionUnsafeReason(join, context)) {
				// The join itself must execute at runtime. Its preserved input can
				// still receive external predicates on its grouping or joining key.
				CollectTableOperators(*join.children[join.join_type == JoinType::LEFT ? 0 : 1], true);
				return;
			}
		}
		// Maximal subtree without an inner equi-join, rooted at a non-
		// transparent operator (FILTER, GET, CHUNK_GET, CROSS_PRODUCT, MARK
		// JOIN, OUTER JOIN, …). Admit it.
		AddTableOperator(op);
		return;
	}
	// Subtree contains inner equi-join(s); descend.
	for (auto &child : op.children) {
		CollectTableOperators(*child, has_join_above || op.children.size() > 1);
	}
}

} // namespace duckdb
