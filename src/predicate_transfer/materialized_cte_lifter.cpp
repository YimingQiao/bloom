#include "predicate_transfer/materialized_cte_lifter.hpp"
#include "predicate_transfer/bloom_log.hpp"
#include "predicate_transfer/rpt_result_collector.hpp"
#include "predicate_transfer/table_operator_manager.hpp"

#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "predicate_transfer/predicate_transfer_optimizer.hpp"
#include "predicate_transfer/join_graph/filter_target.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

namespace duckdb {

static bool ReferencesCTE(const LogicalOperator &op, TableIndex target) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF && op.Cast<LogicalCTERef>().cte_index == target) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReferencesCTE(*child, target)) {
			return true;
		}
	}
	return false;
}

static bool HasFreeCTERef(const LogicalOperator &op, unordered_set<TableIndex> &bound) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		return !bound.count(op.Cast<LogicalCTERef>().cte_index);
	}
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		if (HasFreeCTERef(*op.children[0], bound)) {
			return true;
		}
		auto id = op.Cast<LogicalMaterializedCTE>().table_index;
		bound.insert(id);
		auto unresolved = HasFreeCTERef(*op.children[1], bound);
		bound.erase(id);
		return unresolved;
	}
	for (auto &child : op.children) {
		if (HasFreeCTERef(*child, bound)) {
			return true;
		}
	}
	return false;
}

// WITH a, b AS (... FROM a) can optimize b before a when all uses of
// a are inside b. Move the original definition, retaining its shared identity.
static unique_ptr<LogicalOperator> *SoleDependentDefinition(LogicalOperator &body, TableIndex id) {
	auto *node = &body;
	while (true) {
		if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			node = node->children[0].get();
			continue;
		}
		if (node->type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			return nullptr;
		}
		if (ReferencesCTE(*node->children[0], id)) {
			return ReferencesCTE(*node->children[1], id) ? nullptr : &node->children[0];
		}
		node = node->children[1].get();
	}
}

using ConsumerSlots = vector<unique_ptr<LogicalOperator> *>;

// Collect every use for the OR-of-consumers rule, even when a use is outside
// the schedulable outer graph. In that case local demand is still available.
static bool FindConsumers(unique_ptr<LogicalOperator> &node, TableIndex cte, ConsumerSlots &slots, bool visible = true,
                          bool above_joins = true) {
	if (node->type == LogicalOperatorType::LOGICAL_CTE_REF) {
		if (node->Cast<LogicalCTERef>().cte_index != cte) {
			return true;
		}
		slots.push_back(&node);
		return visible;
	}
	if (node->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		const bool producer = FindConsumers(node->children[0], cte, slots, false);
		const bool consumer = FindConsumers(node->children[1], cte, slots, visible, above_joins);
		return producer && consumer;
	}
	switch (node->type) {
	case LogicalOperatorType::LOGICAL_UNION:
		visible &= node->Cast<LogicalSetOperation>().setop_all;
		break;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		visible &= node->Cast<LogicalComparisonJoin>().join_type == JoinType::INNER;
		above_joins = false;
		break;
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		visible &= above_joins;
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
		break;
	default:
		visible = false;
		break;
	}
	bool all_visible = true;
	for (auto &child : node->children) {
		if (!FindConsumers(child, cte, slots, visible, above_joins)) {
			all_visible = false;
		}
	}
	return all_visible;
}

unique_ptr<ColumnDataCollection> MaterializedCTELifter::MaterializeDefinition(unique_ptr<LogicalOperator> definition) {
	PredicateTransferOptimizer sub_optimizer(optimizer, context, config);
	return ExecutePlan(sub_optimizer.Optimize(std::move(definition)));
}

void MaterializedCTELifter::Materialize(PendingCTE &group, const vector<ScanTransferFilter> &filters) {
	D_ASSERT(group.definition && !group.scans.empty());
	auto restricted_inputs =
	    PushCTEPredicates(group.definition, group.scans, filters, group.predicates, config.log_transfer_steps);
	auto data = MaterializeDefinition(std::move(group.definition));
	auto rows = data->Count();
	group.scans.front()->collection->Swap(*data);
	for (auto *ref : group.scans) {
		ref->SetEstimatedCardinality(rows);
	}
	group.predicates.clear();
	LogBloomCTEMaterialized(context, group.id.index, rows, group.scans.size(), restricted_inputs);
}

void MaterializedCTELifter::MaterializeRemaining() {
	for (auto &group : pending) {
		if (group.definition) {
			Materialize(group, {});
		}
	}
}

unique_ptr<LogicalOperator> MaterializedCTELifter::Lift(unique_ptr<LogicalOperator> op, bool scope_root) {
	if (!op) {
		return op;
	}
	if (op->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		// Recursive CTEs are out of scope for this lifter; the surrounding
		// PredicateTransferOptimizer handles them via independent sub-scopes.
		return op;
	}
	if (op->type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		for (auto &child : op->children) {
			bool same_scope = scope_root && op->children.size() == 1 &&
			                  (op->type == LogicalOperatorType::LOGICAL_PROJECTION ||
			                   op->type == LogicalOperatorType::LOGICAL_ORDER_BY);
			child = Lift(std::move(child), same_scope);
		}
		return op;
	}

	auto &mat_cte = op->Cast<LogicalMaterializedCTE>();
	auto cte_index = mat_cte.table_index;

	// A definition that still refers to an earlier, retained CTE is not
	// self-contained and cannot be executed during optimization.
	unordered_set<TableIndex> bound;
	if (HasFreeCTERef(*op->children[0], bound)) {
		if (config.log_transfer_steps) {
			fprintf(stderr, "[Bloom-Excitation] CTE %llu retained: unresolved_cte_dependency\n",
			        static_cast<unsigned long long>(cte_index.index));
		}
		op->children[1] = Lift(std::move(op->children[1]), false);
		return op;
	}

	// 1. Check the untouched logical definition before running child Bloom or
	//    constructing a physical plan.
	if (auto unsafe_reason = OptimizerExecutionUnsafeReason(*op->children[0], context)) {
		if (config.log_transfer_steps) {
			fprintf(stderr, "[Bloom-Excitation] CTE %llu retained: %s\n",
			        static_cast<unsigned long long>(cte_index.index), unsafe_reason);
		}
		op->children[1] = Lift(std::move(op->children[1]), false);
		return op;
	}

	if (scope_root) {
		if (auto *dependent = SoleDependentDefinition(*op->children[1], cte_index)) {
			auto body = std::move(op->children[1]);
			op->children[1] = std::move(*dependent);
			*dependent = std::move(op);
			return Lift(std::move(body), true);
		}
	}

	ConsumerSlots slots;
	const bool all_visible = FindConsumers(op->children[1], cte_index, slots);
	auto &definition = *op->children[0];
	definition.ResolveOperatorTypes();
	bool compatible = !slots.empty();
	for (auto *slot : slots) {
		compatible &= (*slot)->Cast<LogicalCTERef>().chunk_types == definition.types;
	}
	// A consumer with a different layout must retain its native producer.
	if (!compatible) {
		return op;
	}

	bool can_handoff = false;
	for (auto binding : definition.GetColumnBindings()) {
		if (!predicate_transfer_graph::FindPredicateTargets(definition, binding).empty()) {
			can_handoff = true;
			break;
		}
	}
	PendingCTE group;
	group.id = cte_index;
	group.definition = std::move(op->children[0]);
	if (can_handoff) {
		CollectCTEPredicates(*op->children[1], cte_index, group.predicates);
	}
	auto data = make_shared_ptr<ColumnDataCollection>(context, definition.types);
	for (auto *slot : slots) {
		auto &ref = (*slot)->Cast<LogicalCTERef>();
		auto scan = make_uniq<LogicalColumnDataGet>(ref.table_index, ref.chunk_types,
		                                            optionally_owned_ptr<ColumnDataCollection>(data));
		scan->SetEstimatedCardinality(ref.EstimateCardinality(context));
		group.scans.push_back(scan.get());
		*slot = std::move(scan);
	}
	if (scope_root && can_handoff && all_visible) {
		pending.push_back(std::move(group));
	} else {
		Materialize(group, {});
	}
	return Lift(std::move(op->children[1]), scope_root);
}

unique_ptr<ColumnDataCollection> MaterializedCTELifter::ExecutePlan(unique_ptr<LogicalOperator> plan) {
	plan->ResolveOperatorTypes();

	PhysicalPlanGenerator generator(context);
	auto physical_plan = generator.Plan(std::move(plan));

	PreparedStatementData stmt_data(StatementType::SELECT_STATEMENT);
	stmt_data.physical_plan = std::move(physical_plan);

	auto &root = stmt_data.physical_plan->Root();
	stmt_data.types = root.types;
	stmt_data.names.resize(stmt_data.types.size());
	for (idx_t i = 0; i < stmt_data.types.size(); i++) {
		stmt_data.names[i] = Identifier("col" + std::to_string(i));
	}

	auto &client_data = ClientData::Get(context);
	auto previous_profiler = client_data.profiler;
	client_data.profiler = make_shared_ptr<QueryProfiler>(context);
	Executor executor(context);
	auto collector = GetRPTResultCollector(context, stmt_data);
	executor.Initialize(std::move(collector));

	while (executor.ExecuteTask() != QueryResultState::FINISHED) {
	}
	auto result = executor.GetResult();
	D_ASSERT(result);
	executor.CancelTasks();
	if (result->HasError()) {
		client_data.profiler = std::move(previous_profiler);
		result->ThrowError();
	}
	auto result_data = result->TakeCollection();

	client_data.profiler = std::move(previous_profiler);
	return result_data;
}

} // namespace duckdb
