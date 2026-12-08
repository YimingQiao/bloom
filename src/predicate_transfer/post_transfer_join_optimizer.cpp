#include "predicate_transfer/post_transfer_join_optimizer.hpp"
#include "duckdb/optimizer/build_probe_side_optimizer.hpp"
#include "duckdb/optimizer/join_order/join_order_optimizer.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"

namespace duckdb {
namespace {

// JoinOrderOptimizer accepts caller-provided relation statistics for CTE references.
// Keep each boundary's actual bindings (including sparse column indexes) and put
// its original plan back before execution. Native passes cannot enter the boundary.
class PostTransferInput : public LogicalCTERef {
public:
	PostTransferInput(TableIndex id, LogicalOperator &input) : LogicalCTERef(id, id, input.types, {}), input(input) {
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return input.GetColumnBindings();
	}
	vector<TableIndex> GetTableIndex() const override {
		vector<TableIndex> indexes;
		for (auto binding : input.GetColumnBindings()) {
			if (std::find(indexes.begin(), indexes.end(), binding.table_index) == indexes.end()) {
				indexes.push_back(binding.table_index);
			}
		}
		return indexes;
	}

private:
	LogicalOperator &input;
};

bool CanChangeJoin(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return false;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	return !join.filter_pushdown &&
	       (join.join_type == JoinType::INNER || join.join_type == JoinType::LEFT ||
	        join.join_type == JoinType::RIGHT) &&
	       !join.conditions.empty() &&
	       std::all_of(join.conditions.begin(), join.conditions.end(), [](const JoinCondition &c) {
		       return c.IsComparison() && c.GetComparisonType() == ExpressionType::COMPARE_EQUAL &&
		              c.GetLHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
		              c.GetRHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
	       });
}

bool IsInnerRegion(LogicalOperator &op) {
	return CanChangeJoin(op) && op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER && !op.HasProjectionMap();
}

void CollectInputs(LogicalOperator &join, bool inner, vector<unique_ptr<LogicalOperator> *> &inputs) {
	for (auto &child : join.children) {
		if (inner && IsInnerRegion(*child)) {
			CollectInputs(*child, true, inputs);
		} else {
			inputs.push_back(&child);
		}
	}
}

using SavedInputs = unordered_map<TableIndex, unique_ptr<LogicalOperator>>;

void RestoreInputs(unique_ptr<LogicalOperator> &op, SavedInputs &inputs, bool leaves_only) {
	if (op->type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto entry = inputs.find(op->Cast<LogicalCTERef>().cte_index);
		if (entry != inputs.end() && (!leaves_only || entry->second->children.empty())) {
			op = std::move(entry->second);
			inputs.erase(entry);
		}
		return;
	}
	for (auto &child : op->children) {
		RestoreInputs(child, inputs, leaves_only);
	}
}

using PostTransferStats = reference_map_t<LogicalOperator, RelationStats>;

void SetStatsCardinality(RelationStats &stats, idx_t rows) {
	stats.cardinality = rows;
	// The complete domain is unchanged by a transfer; only current domains
	// are bounded by the new materialized cardinality.
	stats.CapCurrentDomainsToCardinality();
}

bool OptimizeRegion(Optimizer &optimizer, LogicalOperator &plan, const reference_set_t<LogicalOperator> &updated,
                    const PostTransferStats &stats, bool log_steps) {
	// These parents establish their own output schema using bound columns.
	if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION &&
	    plan.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &root = plan.children[0];
	if (!CanChangeJoin(*root)) {
		return false;
	}
	bool positional = false;
	LogicalOperatorVisitor::EnumerateExpressions(plan, [&](unique_ptr<Expression> *expr) {
		if (*expr) {
			ExpressionIterator::EnumerateExpression(
			    *expr, [&](Expression &e) { positional |= e.GetExpressionType() == ExpressionType::BOUND_REF; });
		}
	});
	if (positional) {
		return false;
	}
	const bool inner = IsInnerRegion(*root);
	vector<unique_ptr<LogicalOperator> *> inputs;
	CollectInputs(*root, inner, inputs);
	if (std::none_of(inputs.begin(), inputs.end(), [&](auto slot) { return updated.count(**slot); })) {
		return false;
	}
	const bool reorder = inner && inputs.size() > 2 && !optimizer.OptimizerDisabled(OptimizerType::JOIN_ORDER) &&
	                     std::all_of(inputs.begin(), inputs.end(), [&](auto slot) { return stats.count(**slot); });
	const bool orient = !optimizer.OptimizerDisabled(OptimizerType::BUILD_SIDE_PROBE_SIDE);
	if (!reorder && !orient) {
		return false;
	}
	root->ResolveOperatorTypes();
	for (auto slot : inputs) {
		if ((*slot)->types.empty() || (*slot)->types.size() != (*slot)->GetColumnBindings().size()) {
			return false;
		}
	}
	if (log_steps) {
		fprintf(stderr, "[Bloom-PostTransfer] inputs=%llu join_order=%d build_probe=%d join=%s left=%s right=%s\n",
		        static_cast<unsigned long long>(inputs.size()), reorder, orient,
		        JoinTypeToString(root->Cast<LogicalComparisonJoin>().join_type).c_str(),
		        root->children[0]->GetName().c_str(), root->children[1]->GetName().c_str());
	}
	const auto prior_rows =
	    root->has_estimated_cardinality ? optional_idx(root->estimated_cardinality) : optional_idx();
	SavedInputs originals;
	JoinOrderOptimizer order(optimizer.context);
	for (auto slot : inputs) {
		auto &op = **slot;
		if (!reorder && op.children.empty()) {
			continue;
		}
		auto rows = op.has_estimated_cardinality ? op.estimated_cardinality : op.EstimateCardinality(optimizer.context);
		auto id = optimizer.binder.GenerateTableIndex();
		if (reorder) {
			auto input_stats = stats.at(op);
			order.AddMaterializedCTEStats(id, std::move(input_stats));
		}
		auto boundary = make_uniq<PostTransferInput>(id, op);
		originals.emplace(id, std::move(*slot));
		*slot = std::move(boundary);
		(*slot)->SetEstimatedCardinality(rows);
	}
	if (reorder) {
		root = order.Optimize(std::move(root));
	}
	if (orient) {
		if (reorder) {
			RestoreInputs(root, originals, true);
		}
		BuildProbeSideOptimizer sides(optimizer.context, *root);
		sides.VisitOperator(*root);
	}
	RestoreInputs(root, originals, false);
	D_ASSERT(originals.empty());
	root->ResolveOperatorTypes();
	return reorder && root->has_estimated_cardinality &&
	       (!prior_rows.IsValid() || prior_rows.GetIndex() != root->estimated_cardinality);
}

optional_ptr<const RelationStats> OptimizeRegions(Optimizer &optimizer, LogicalOperator &op,
                                                  reference_set_t<LogicalOperator> &updated, PostTransferStats &stats,
                                                  bool log_steps) {
	vector<reference<const RelationStats>> children;
	for (auto &child : op.children) {
		auto child_stats = OptimizeRegions(optimizer, *child, updated, stats, log_steps);
		if (child_stats) {
			children.emplace_back(*child_stats);
		}
	}
	// Extract column statistics before the join inputs can be reordered.
	auto result = RelationStatisticsHelper::ExtractOperatorStats(op, optimizer.context, children);
	bool reestimated = OptimizeRegion(optimizer, op, updated, stats, log_steps);
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && (reestimated || updated.count(*op.children[0]))) {
		op.SetEstimatedCardinality(op.children[0]->estimated_cardinality);
		updated.insert(op);
		if (log_steps) {
			fprintf(stderr, "[Bloom-PostTransfer] projection rows=%llu\n",
			        static_cast<unsigned long long>(op.estimated_cardinality));
		}
	}
	if (!result || !result->stats_initialized || !result->MatchesBindings(op.GetColumnBindings())) {
		return nullptr;
	}
	// Keep DuckDB's plan cardinality at boundaries such as joins and aggregates.
	// The generic stats extractor also provides column stats, but its join row
	// estimate is just the larger input and is unsuitable for reorientation.
	if (op.has_estimated_cardinality) {
		SetStatsCardinality(*result, op.estimated_cardinality);
	} else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return nullptr;
	}
	return stats.emplace(op, std::move(*result)).first->second;
}

} // namespace

void OptimizePostTransferJoins(Optimizer &optimizer, LogicalOperator &plan,
                               const reference_set_t<LogicalOperator> &transfer_inputs, bool log_steps) {
	if (optimizer.OptimizerDisabled(OptimizerType::JOIN_ORDER) &&
	    optimizer.OptimizerDisabled(OptimizerType::BUILD_SIDE_PROBE_SIDE)) {
		return;
	}
	PostTransferStats stats;
	auto updated = transfer_inputs;
	OptimizeRegions(optimizer, plan, updated, stats, log_steps);
}

} // namespace duckdb
