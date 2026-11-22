#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/storage/data_table.hpp"
#include "predicate_transfer/join_graph/filter_target.hpp"
#include "predicate_transfer/materialized_cte_lifter.hpp"
#include "predicate_transfer/transfer_plan/excitation_graph/excitation_graph_manager.hpp"
#include "predicate_transfer/cardinality_estimation/sampling_estimator/sampling_estimator.hpp"
#include "predicate_transfer/bloom_log.hpp"
#include "predicate_transfer/table_operator_manager.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"

#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "predicate_transfer/filter/table_filter.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <iostream>
#include <limits>
#include <numeric>
#include <sstream>

namespace duckdb {

idx_t ExcitationGraphManager::SaturatingAdd(idx_t left, idx_t right) {
	return right > std::numeric_limits<idx_t>::max() - left ? std::numeric_limits<idx_t>::max() : left + right;
}

idx_t ExcitationGraphManager::SaturatingMultiply(idx_t left, idx_t right) {
	return left != 0 && right > std::numeric_limits<idx_t>::max() / left ? std::numeric_limits<idx_t>::max()
	                                                                     : left * right;
}

template <class T>
static shared_ptr<T> HoldMemoryState(shared_ptr<T> value, const shared_ptr<TemporaryMemoryState> &memory_state) {
	if (!value || !memory_state) {
		return value;
	}
	auto *raw = value.get();
	auto retained_state = memory_state;
	// The deleter releases the payload first, so BufferAllocator returns its
	// bytes before the last execution object unregisters the reservation.
	return shared_ptr<T>(raw, [value = std::move(value), retained_state = std::move(retained_state)](T *) mutable {
		value.reset();
		retained_state.reset();
	});
}

void ExcitationGraphManager::InitializeMemoryBudget() {
	if (memory_state_) {
		memory_state_->SetZero();
		memory_state_.reset();
	}
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	auto limit = buffer_manager.GetOperatorMemoryLimit();
	auto used = buffer_manager.GetUsedMemory();
	memory_budget_ = used < limit ? limit - used : 0;
	if (memory_budget_ == 0) {
		return;
	}
	auto state = TemporaryMemoryManager::Get(context).Register(context);
	memory_state_ = shared_ptr<TemporaryMemoryState>(std::move(state));
	// Bloom cannot make progress on a partial reservation because it deliberately
	// has no spill path. Do not claim DuckDB's per-operator minimum as usable;
	// every phase below must obtain its complete projected peak.
	memory_state_->SetMinimumReservation(0);
	ResizeMemoryReservation(memory_budget_);
}

idx_t ExcitationGraphManager::EstimateCollectionMemory(idx_t rows, const vector<LogicalType> &types) const {
	idx_t row_width = 0;
	for (auto &type : types) {
		idx_t width;
		switch (type.InternalType()) {
		case PhysicalType::VARCHAR:
			// string_t plus a conservative allowance for non-inlined payload.
			width = 64;
			break;
		case PhysicalType::LIST:
		case PhysicalType::STRUCT:
		case PhysicalType::ARRAY:
			width = 128;
			break;
		default:
			width = MaxValue<idx_t>(GetTypeIdSize(type.InternalType()), 8);
			break;
		}
		// Include validity and per-vector bookkeeping conservatively per row.
		row_width = SaturatingAdd(row_width, SaturatingAdd(width, 1));
	}
	return SaturatingAdd(SaturatingMultiply(rows, row_width), SaturatingMultiply(types.size(), 4096));
}

idx_t ExcitationGraphManager::EstimateInitialSampleMemory() const {
	idx_t total = 0;
	unordered_set<const TableCatalogEntry *> seen_tables;
	for (auto &entry : table_operator_manager.GetAllTableOperators()) {
		auto &op = entry.second.get();
		const LogicalOperator *leaf = &op;
		while (leaf->type != LogicalOperatorType::LOGICAL_GET && leaf->type != LogicalOperatorType::LOGICAL_CHUNK_GET &&
		       !leaf->children.empty()) {
			leaf = leaf->children[0].get();
		}
		if (leaf->type != LogicalOperatorType::LOGICAL_GET) {
			continue;
		}
		auto &get = leaf->Cast<LogicalGet>();
		auto table = get.GetTable();
		auto input_rows = MaxValue<idx_t>(ComputeBaseTableRows(op), op.estimated_cardinality);
		auto target_rows = config.sampling.target_rows;
		if (config.sampling.mode == RPTSamplingMode::INSTANT &&
		    config.sampling.instant_access == RPTInstantAccessMode::SCATTERED) {
			target_rows =
			    SaturatingMultiply(config.sampling.instant_access_points, config.sampling.instant_rows_per_access);
		}
		auto rows = MinValue<idx_t>(input_rows, target_rows);
		// Use the full storage schema for admission. Instant sampling normally
		// narrows this set, but op.types can omit filter-only columns and would
		// underestimate the allocation in exactly the cases where safety matters.
		auto collection_memory = EstimateCollectionMemory(rows, get.returned_types);
		// Only memory-cached prepared samples are shared across self-join
		// references. Instant samples and non-memory-cached prepared samples are
		// acquired independently. Every logical reference can additionally own a
		// different local-predicate view.
		auto shares_raw_sample =
		    table && config.sampling.mode == RPTSamplingMode::PREPARED && config.sampling.prepared_memory_cache;
		if (!shares_raw_sample || seen_tables.insert(table.get()).second) {
			total = SaturatingAdd(total, collection_memory);
		}
		total = SaturatingAdd(total, collection_memory);
	}
	return total;
}

void ExcitationGraphManager::EstimateFilterMemory(idx_t rows, const vector<shared_ptr<GraphEdge>> &edges,
                                                  idx_t &persistent, idx_t &temporary) const {
	persistent = 0;
	temporary = 0;
	vector<vector<ColumnBinding>> spec_bindings;
	vector<vector<LogicalType>> spec_types;
	vector<bool> spec_tracks_exact_domain;
	auto reserve_spec = [&](vector<ColumnBinding> sorted_bindings, vector<LogicalType> sorted_types,
	                        bool track_exact_domain) {
		idx_t existing = DConstants::INVALID_INDEX;
		for (idx_t spec_idx = 0; spec_idx < spec_bindings.size(); spec_idx++) {
			if (spec_bindings[spec_idx] == sorted_bindings && spec_types[spec_idx] == sorted_types) {
				existing = spec_idx;
				break;
			}
		}
		if (existing != DConstants::INVALID_INDEX) {
			spec_tracks_exact_domain[existing] = spec_tracks_exact_domain[existing] || track_exact_domain;
			return;
		}
		spec_bindings.push_back(std::move(sorted_bindings));
		spec_types.push_back(std::move(sorted_types));
		spec_tracks_exact_domain.push_back(track_exact_domain);
	};
	for (auto &edge : edges) {
		if (edge->disjunction) {
			for (idx_t i = 0; i < edge->source_columns.size(); ++i) {
				reserve_spec({edge->source_columns[i]}, {edge->return_types[i]}, false);
			}
			continue;
		}
		vector<idx_t> order(edge->source_columns.size());
		std::iota(order.begin(), order.end(), idx_t {0});
		std::sort(order.begin(), order.end(), [&](idx_t left_idx, idx_t right_idx) {
			const auto &left = edge->source_columns[left_idx];
			const auto &right = edge->source_columns[right_idx];
			return left.table_index.index == right.table_index.index ? left.column_index < right.column_index
			                                                         : left.table_index.index < right.table_index.index;
		});
		vector<ColumnBinding> sorted_bindings;
		vector<LogicalType> sorted_types;
		for (auto index : order) {
			sorted_bindings.push_back(edge->source_columns[index]);
			sorted_types.push_back(edge->return_types[index]);
		}
		if (config.enable_filter_cache) {
			auto snapshot = state_.Lineage().MakeSnapshot(sorted_bindings);
			if (filter_cache_.Lookup(snapshot)) {
				continue;
			}
		}
		bool track_exact_domain = config.excitation_mode == RPTExcitationMode::JOIN_KEY_NDV &&
		                          sorted_bindings.size() == 1 && edge->dest_columns.size() == 1 &&
		                          equality_domains_.Tracks(sorted_bindings.front(), edge->dest_columns.front());
		reserve_spec(std::move(sorted_bindings),std::move(sorted_types),track_exact_domain);
	}

	auto thread_count = MaxValue<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads(), 1);
	for (idx_t spec_idx = 0; spec_idx < spec_bindings.size(); spec_idx++) {
		auto &types = spec_types[spec_idx];
		bool prefix_candidate = types.size() == 1 && types.front().IsIntegral() &&
		                        types.front() != LogicalType::UBIGINT && types.front() != LogicalType::HUGEINT &&
		                        types.front() != LogicalType::UHUGEINT;
		idx_t filter_bytes;
		idx_t build_bytes = 0;
		if (prefix_candidate) {
			// Prefix filters are chosen for a span of at most max(rows * 128,
			// 8M) bits. Account for the largest possible final bitmap and every
			// task-private build lane before construction starts.
			filter_bytes = SaturatingAdd(MaxValue<idx_t>(1024ULL * 1024ULL, SaturatingMultiply(rows, 16)), 64);
			auto private_bytes = SaturatingMultiply(filter_bytes, thread_count);
			build_bytes = private_bytes <= 16ULL * 1024ULL * 1024ULL ? private_bytes : filter_bytes;
			if (spec_tracks_exact_domain[spec_idx]) {
				build_bytes = SaturatingAdd(build_bytes, SaturatingMultiply(thread_count, 1024ULL * 1024ULL + 64));
			}
		} else {
			// DuckDB's Bloom filter uses 12 bits/key rounded to a power of two.
			// Four bytes/key safely covers rounding and the aligned allocation.
			filter_bytes = SaturatingAdd(MaxValue<idx_t>(512, SaturatingMultiply(rows, 4)), 64);
		}
		persistent = SaturatingAdd(persistent, filter_bytes);
		temporary = SaturatingAdd(temporary, build_bytes);
	}
}

idx_t ExcitationGraphManager::RetainedMemoryUsage() const {
	idx_t retained = executor_.MaterializedMemoryUsage();
	retained = SaturatingAdd(retained, filter_memory_used_);
	if (estimator_) {
		retained = SaturatingAdd(retained, estimator_->MemoryUsage());
	}
	return retained;
}

void ExcitationGraphManager::AccountFilterMemory(const shared_ptr<RPTFilter> &filter) {
	if (!filter || !accounted_filters_.insert(filter.get()).second) {
		return;
	}
	filter_memory_used_ = SaturatingAdd(filter_memory_used_, filter->MemoryUsage());
}

void ExcitationGraphManager::ResizeMemoryReservation(idx_t size) {
	if (!memory_state_) {
		return;
	}
	if (size == 0) {
		memory_state_->SetZero();
	} else {
		memory_state_->SetRemainingSizeAndUpdateReservation(context, size);
	}
}

bool ExcitationGraphManager::FitsMemoryBudget(idx_t retained, idx_t additional) {
	if (retained > memory_budget_ || additional > memory_budget_ - retained) {
		return false;
	}
	auto required = retained + additional;
	ResizeMemoryReservation(required);
	if (config.log_transfer_steps) {
		std::cerr << "[Bloom-Memory] admission required=" << required
		          << " reservation=" << (memory_state_ ? memory_state_->GetReservation() : 0)
		          << " budget=" << memory_budget_ << '\n';
	}
	if (required > 0 && (!memory_state_ || memory_state_->GetReservation() < required)) {
		return false;
	}
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	auto limit = buffer_manager.GetOperatorMemoryLimit();
	auto used = buffer_manager.GetUsedMemory();
	auto available = used < limit ? limit - used : 0;
	return additional <= available;
}

shared_ptr<ColumnDataCollection>
ExcitationGraphManager::RetainMaterializedDataForExecution(shared_ptr<ColumnDataCollection> data,
                                                           bool owns_materialized_data) {
	if (!data || !owns_materialized_data) {
		return data;
	}
	if (execution_collections_.insert(data.get()).second) {
		execution_memory_used_ = SaturatingAdd(execution_memory_used_, data->AllocationSize());
	}
	return HoldMemoryState(std::move(data), memory_state_);
}

shared_ptr<RPTFilter> ExcitationGraphManager::RetainFilterForExecution(shared_ptr<RPTFilter> filter) {
	if (!filter) {
		return filter;
	}
	if (execution_filters_.insert(filter.get()).second) {
		execution_memory_used_ = SaturatingAdd(execution_memory_used_, filter->MemoryUsage());
	}
	return HoldMemoryState(std::move(filter), memory_state_);
}

void ExcitationGraphManager::FinalizeMemoryReservationForExecution() {
	D_ASSERT(execution_memory_used_ <= memory_budget_);
	if (execution_memory_used_ > memory_budget_) {
		throw OutOfMemoryException("Bloom retained %s for execution, exceeding its %s memory budget",
		                           StringUtil::BytesToHumanReadableString(execution_memory_used_),
		                           StringUtil::BytesToHumanReadableString(memory_budget_));
	}
	if (execution_memory_used_ > 0) {
		D_ASSERT(memory_state_);
		if (!memory_state_) {
			throw InternalException("Bloom retained execution memory without a temporary-memory state");
		}
		memory_state_->SetMinimumReservation(execution_memory_used_);
	}
	ResizeMemoryReservation(execution_memory_used_);
	if (execution_memory_used_ > 0 && memory_state_->GetReservation() < execution_memory_used_) {
		throw OutOfMemoryException("DuckDB could reserve only %s of the %s retained by Bloom for query execution",
		                           StringUtil::BytesToHumanReadableString(memory_state_->GetReservation()),
		                           StringUtil::BytesToHumanReadableString(execution_memory_used_));
	}
}

void ExcitationGraphManager::StopForMemory(const char *phase, idx_t requested, idx_t retained) {
	memory_stopped_ = true;
	auto whole_query_fallback = materialized_source_count_ == 0;
	if (ClientConfig::GetConfig(context).enable_profiler || config.log_transfer_steps) {
		std::cerr << "[Bloom-Memory] transfer stopped phase=" << phase << " requested=" << requested
		          << " retained=" << retained << " budget=" << memory_budget_
		          << " completed_sources=" << materialized_source_count_ << '\n';
	}
	if (whole_query_fallback) {
		result_transfer_steps.clear();
		executor_.Clear();
		cascade_filters_.clear();
		row_id_filters_.clear();
		direct_filters_.clear();
		filter_cache_ = RPTFilterCache {};
		filter_memory_used_ = 0;
		accounted_filters_.clear();
		estimator_.reset();
		ResizeMemoryReservation(0);
	}
	// Release abandoned query-local state before asking the log storage for
	// memory on the whole-query fallback path.
	LogBloomMemoryStopped(context, phase, whole_query_fallback, requested, retained, memory_budget_,
	                      materialized_source_count_);
}

//===--------------------------------------------------------------------===//
// ExcitationGraphManager — Initialization
//===--------------------------------------------------------------------===//

void ExcitationGraphManager::InitEstimator() {
	estimator_ = make_uniq<SamplingCardinalityEstimator>(context, config.sampling);
}

optional_idx ExcitationGraphManager::FilteredCardinality(idx_t table_id) const {
	if (!state_.HasCardinality(table_id)) {
		return {};
	}
	// A sampled zero must never stand in for a proven empty scan.
	return MaxValue<idx_t>(1, LossyNumericCast<idx_t>(state_.Cardinality(table_id)));
}

idx_t ExcitationGraphManager::ComputeBaseTableRows(const LogicalOperator &op) const {
	// Walk through the operator tree to find the underlying LogicalGet.
	const LogicalOperator *leaf = &op;
	while (leaf->type != LogicalOperatorType::LOGICAL_GET && !leaf->children.empty()) {
		leaf = leaf->children[0].get();
	}

	idx_t base_rows = op.estimated_cardinality;
	if (leaf->type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = leaf->Cast<LogicalGet>();
		if (auto entry = get.GetTable()) {
			base_rows = entry->GetStorage().GetTotalRows();
		}
	}
	return base_rows;
}

// DuckDB can push a TopN boundary through the probe pipeline. For a simple
// inner equijoin it may put the ranked relation on the build side instead:
// avoid eagerly collecting that relation just to produce a transfer filter.
static LogicalOperator &BelowProjectionsAndFilters(LogicalOperator &op) {
	auto *node = &op;
	while (node->type == LogicalOperatorType::LOGICAL_PROJECTION || node->type == LogicalOperatorType::LOGICAL_FILTER) {
		node = node->children[0].get();
	}
	return *node;
}

static void FindRankedScans(LogicalTopN &top, unordered_set<const LogicalOperator *> &scans) {
	auto &input = *top.children[0];
	auto &first_key = *top.orders.front().expression;
	if (top.dynamic_filter && first_key.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		JoinFilterPushdownColumn key;
		key.probe_column_index = first_key.Cast<BoundColumnRefExpression>().Binding();
		vector<PushdownFilterTarget> targets;
		JoinFilterPushdownOptimizer::GetPushdownFilterTargets(input, {key}, targets);
		for (auto &target : targets) {
			scans.insert(&target.get);
		}
		return;
	}

	auto &node = BelowProjectionsAndFilters(input);
	if (node.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = node.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::INNER || join.conditions.empty() ||
	    !std::all_of(join.conditions.begin(), join.conditions.end(), [](const JoinCondition &cond) {
		    return cond.IsComparison() && cond.GetComparisonType() == ExpressionType::COMPARE_EQUAL;
	    }) || BelowProjectionsAndFilters(*join.children[0]).type != LogicalOperatorType::LOGICAL_GET ||
	    BelowProjectionsAndFilters(*join.children[1]).type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	LogicalGet *ranked = nullptr;
	for (auto &order : top.orders) {
		if (order.expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return;
		}
		auto binding = order.expression->Cast<BoundColumnRefExpression>().Binding();
		auto targets = predicate_transfer_graph::FindFilterTargets(input, binding);
		if (targets.size() != 1 || targets[0].input.type != LogicalOperatorType::LOGICAL_GET ||
		    (ranked && ranked != &targets[0].input)) {
			return;
		}
		ranked = &targets[0].input.Cast<LogicalGet>();
	}
	auto table = ranked->GetTable();
	if (table && table->IsDuckTable()) {
		auto &storage = table->GetStorage();
		auto group = storage.GetRowGroupSize();
		if (storage.GetTotalRows() > group && top.offset < group && top.limit <= group - top.offset) {
			scans.insert(ranked);
		}
	}
}

void ExcitationGraphManager::IdentifyTopNScans(LogicalOperator &plan) {
	topn_receivers_.clear();
	if (!config.protect_topn_scan) {
		return;
	}
	unordered_set<const LogicalOperator *> scans;
	std::function<void(LogicalOperator &)> visit = [&](LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_TOP_N) {
			FindRankedScans(op.Cast<LogicalTopN>(), scans);
		}
		for (auto &child : op.children) {
			visit(*child);
		}
	};
	visit(plan);
	if (scans.empty()) {
		return;
	}
	std::function<bool(LogicalOperator &)> contains_scan = [&](LogicalOperator &op) {
		return scans.count(&op) || std::any_of(op.children.begin(), op.children.end(),
		                                       [&](const auto &child) { return contains_scan(*child); });
	};
	for (auto &entry : table_operator_manager.GetAllTableOperators()) {
		if (contains_scan(entry.second.get())) {
			topn_receivers_.insert(entry.first);
		}
	}
}

void ExcitationGraphManager::InitializeWorkingSet() {
	state_.Reset();
	filter_cache_ = RPTFilterCache {};
	if (config.excitation_mode == RPTExcitationMode::JOIN_KEY_NDV) {
		equality_domains_.Reset(table_groups);
	} else {
		equality_domains_.Reset({});
	}

	const auto &all_tables = table_operator_manager.GetAllTableOperators();
	double small_table_cutoff = 0;
	if (config.activate_small_tables) {
		// Count scan occurrences in this graph. An alias is a separate input;
		// a CTE reference does not add another copy of its producer's rows.
		double log_sum = 0;
		idx_t scan_count = 0;
		for (auto &entry : all_tables) {
			auto &scan = entry.second.get();
			if (scan.type == LogicalOperatorType::LOGICAL_GET) {
				auto rows = ComputeBaseTableRows(scan);
				if (rows > 0) {
					log_sum += std::log(static_cast<double>(rows));
					scan_count++;
				}
			}
		}
		if (scan_count > 1) {
			small_table_cutoff = std::min(2048.0, std::exp(log_sum / scan_count) / 2);
		}
	}

	// Register the union of join-key attributes for each table expression.
	auto init_lineage = [this](idx_t table_id) {
		auto nm_it = neighbor_matrix.find(table_id);
		if (nm_it == neighbor_matrix.end()) {
			return;
		}
		for (auto &neighbor_entry : nm_it->second) {
			for (auto &edge : neighbor_entry.second) {
				state_.Lineage().SeedKey(edge.left_bindings);
			}
		}
	};

	for (auto &entry : all_tables) {
		idx_t table_id = entry.first;
		auto &op = entry.second.get();

		// Protected (e.g. below TOP_N/LIMIT): seed lineage only — do not excite.
		if (protected_tables_.count(table_id)) {
			init_lineage(table_id);
			continue;
		}

		if (table_operator_manager.IsRuntimeCTEInput(table_id)) {
			// Sampling a CTE scan would execute it without its producer. Use
			// DuckDB's estimate only for reporting; never activate this input.
			init_lineage(table_id);
			state_.AddTable(table_id, op.estimated_cardinality, op.estimated_cardinality, false);
			continue;
		}

		// Lifted CTE (bare or FILTER+CHUNK_GET): baseline = CDC size from the
		// leaf; pre-register so RewriteQueryPlan can take MemoryScan.
		const LogicalOperator *leaf = &op;
		while (leaf->type == LogicalOperatorType::LOGICAL_FILTER && leaf->children.size() == 1) {
			leaf = leaf->children[0].get();
		}
		if (leaf->type == LogicalOperatorType::LOGICAL_CHUNK_GET) {
			auto &chunk_get = leaf->Cast<LogicalColumnDataGet>();
			double base_rows = chunk_get.collection ? static_cast<double>(chunk_get.collection->Count()) : 0;
			// If a FILTER sits above CHUNK_GET we need the estimator for the
			// post-filter cardinality; for bare CHUNK_GET card == baseline.
			double row_count = (leaf == &op) ? base_rows : static_cast<double>(estimator_->Estimate(op));
			init_lineage(table_id);
			state_.AddTable(table_id, row_count, base_rows, true);
			state_.SetFilterTime(table_id, leaf == &op ? 0 : estimator_->FilterTimeMS());
			executor_.Register(op);
			continue;
		}

		double true_card = static_cast<double>(estimator_->Estimate(op));
		double base_rows = static_cast<double>(ComputeBaseTableRows(op));
		bool small_source = op.type == LogicalOperatorType::LOGICAL_GET && base_rows > 0 &&
		                    base_rows <= small_table_cutoff && neighbor_matrix.count(table_id);
		bool will_be_active = small_source || true_card < base_rows * config.excitation_threshold;
		init_lineage(table_id);
		state_.AddTable(table_id, true_card, base_rows, will_be_active);
		state_.SetFilterTime(table_id, estimator_->FilterTimeMS());
	}

	// Reverse adjacency for O(neighbors) incoming-edge lookup in PrepareSourceTable.
	for (auto &[src_id, neighbors] : neighbor_matrix) {
		for (auto &[dst_id, edges] : neighbors) {
			for (auto &edge : edges) {
				state_.AddIncomingEdge(dst_id, src_id, edge);
			}
		}
	}
}

//===--------------------------------------------------------------------===//
// ExcitationGraphManager — Edge construction
//===--------------------------------------------------------------------===//

shared_ptr<GraphEdge> ExcitationGraphManager::MakeBloomFilterEdge(idx_t source_id, idx_t dest_id,
                                                                  const EdgeInfo &edge) const {
	auto bf_edge = make_shared_ptr<GraphEdge>(source_id, dest_id);
	bf_edge->disjunction = edge.disjunctive ? &edge : nullptr;
	bf_edge->return_types = edge.return_types;

	// Because EdgeInfo in neighbor_matrix is symmetrically flipped,
	// edge.left_bindings strictly correspond to the source_id, and
	// edge.right_bindings correspond to the dest_id.
	D_ASSERT(!edge.left_bindings.empty());
	D_ASSERT(edge.left_bindings.size() == edge.right_bindings.size());
	D_ASSERT(edge.left_bindings.front().table_index.index == source_id);
	D_ASSERT(edge.right_bindings.front().table_index.index == dest_id);

	bf_edge->source_columns = edge.left_bindings;
	bf_edge->dest_columns = edge.right_bindings;
	return bf_edge;
}

vector<shared_ptr<GraphEdge>> ExcitationGraphManager::CollectOutgoingEdges(idx_t table_id) const {
	vector<shared_ptr<GraphEdge>> result;
	auto it = neighbor_matrix.find(table_id);
	if (it == neighbor_matrix.end()) {
		return result;
	}

	for (auto &neighbor_pair : it->second) {
		idx_t neighbor_id = neighbor_pair.first;
		auto &edges = neighbor_pair.second;
		if (!state_.HasCardinality(neighbor_id)) {
			continue;
		}
		auto neighbor_cardinality = state_.Cardinality(neighbor_id);
		// Skip sending filters to tables that are already small enough —
		// filtering them further has negligible benefit but costs materialization.
		if (table_operator_manager.IsRuntimeCTEInput(neighbor_id)) {
			// A runtime CTE cannot forward any reduction. Avoid materializing a
			// larger source just to probe the smaller consumer once.
			if (neighbor_cardinality > 0 && state_.Cardinality(table_id) >= neighbor_cardinality) {
				continue;
			}
		} else if (neighbor_cardinality <= static_cast<double>(config.small_table_threshold)) {
			continue;
		}

		for (auto &edge : edges) {
			if (edge.protect_right) {
				continue;
			}
			if (edge.disjunctive) {
				auto previous = cascade_filters_.find(neighbor_id);
				auto source = state_.Lineage().MakeSnapshot(edge.left_bindings);
				if (previous != cascade_filters_.end() &&
				    std::any_of(previous->second.begin(), previous->second.end(), [&](const CascadeFilter &cf) {
					    return cf.disjunction == &edge && cf.lineage.expression == source.expression;
				    })) {
					continue;
				}
			} else if (!state_.Lineage().EdgeCarriesNewInfo(edge)) {
				continue;
			}
			result.push_back(MakeBloomFilterEdge(table_id, neighbor_id, edge));
		}
	}
	std::sort(result.begin(), result.end(), [](const shared_ptr<GraphEdge> &left, const shared_ptr<GraphEdge> &right) {
		auto edge_key = [](const GraphEdge &edge) {
			std::stringstream key;
			key << edge.destination << ":";
			vector<idx_t> order(edge.source_columns.size());
			std::iota(order.begin(), order.end(), idx_t {0});
			std::sort(order.begin(), order.end(), [&](idx_t a, idx_t b) {
				const auto &left_binding = edge.source_columns[a];
				const auto &right_binding = edge.source_columns[b];
				if (left_binding.table_index.index != right_binding.table_index.index) {
					return left_binding.table_index.index < right_binding.table_index.index;
				}
				if (left_binding.column_index != right_binding.column_index) {
					return left_binding.column_index < right_binding.column_index;
				}
				return edge.dest_columns[a].column_index < edge.dest_columns[b].column_index;
			});
			for (auto index : order) {
				key << edge.source_columns[index].column_index << ">" << edge.dest_columns[index].column_index << ",";
			}
			return key.str();
		};
		return edge_key(*left) < edge_key(*right);
	});
	return result;
}

//===--------------------------------------------------------------------===//
// ExcitationGraphManager — Cardinality update
//===--------------------------------------------------------------------===//

// A reference receives filters but never acts as a source. Combine all its
// siblings' demands before installing a restriction on a shared definition.
void ExcitationGraphManager::ForwardCTEFilters(const vector<shared_ptr<GraphEdge>> &edges) {
	CTEPredicates forwarded;
	unordered_set<TableIndex> pending;
	for (auto &edge : edges) {
		if (!table_operator_manager.IsRuntimeCTEInput(edge->destination)) {
			continue;
		}
		auto *op = table_operator_manager.GetTableOperator(edge->destination);
		while (op && op->type == LogicalOperatorType::LOGICAL_FILTER) {
			op = op->children[0].get();
		}
		if (op && op->type == LogicalOperatorType::LOGICAL_CTE_REF) {
			pending.insert(op->Cast<LogicalCTERef>().cte_index);
		}
	}
	while (!pending.empty()) {
		auto id = *pending.begin();
		pending.erase(id);
		auto *cte = table_operator_manager.GetCTE(id);
		if (!cte) {
			continue;
		}
		CTEPredicates predicates;
		CollectCTEPredicates(*cte->children[1], id, predicates, &forwarded);
		for (auto &ref : predicates) {
			auto filters = cascade_filters_.find(ref.first.index);
			if (filters == cascade_filters_.end()) {
				continue;
			}
			auto *op = table_operator_manager.GetTableOperator(ref.first.index);
			while (op && op->type == LogicalOperatorType::LOGICAL_FILTER) {
				op = op->children[0].get();
			}
			if (!op || op->type != LogicalOperatorType::LOGICAL_CTE_REF) {
				continue;
			}
			auto &types = op->Cast<LogicalCTERef>().chunk_types;
			for (auto &filter : filters->second) {
				vector<unique_ptr<Expression>> args;
				for (auto binding : filter.bindings) {
					args.push_back(make_uniq<BoundColumnRefExpression>(types[binding.column_index.GetIndex()], binding));
				}
				auto retained = RetainFilterForExecution(filter.filter);
				// Consumers combine their predicates with OR, which requests both
				// selection outputs on an already selected input.
				ref.second.push_back(RPTTableFilter::MakeComposite(std::move(retained), std::move(args)));
				state_.Lineage().RegisterCTEFilter(*ref.second.back(), filter.bindings, filter.acceptance);
			}
		}
		unordered_set<idx_t> changed;
		PruneDependentUnnestDemand(*cte, predicates);
		PushCTEPredicates(cte->children[0], predicates, config.log_transfer_steps,
		                  [&](LogicalOperator &input, const Expression &condition, bool on_scan) {
			auto table = TableOperatorManager::GetScalarTableIndex(input);
			if (input.type == LogicalOperatorType::LOGICAL_CTE_REF) {
				pending.insert(input.Cast<LogicalCTERef>().cte_index);
				return;
			}
			auto *op = table_operator_manager.GetTableOperator(table);
			// A wrapper above a bare GET is outside the SSPT scanner. Only
			// claim a condition the source actually enforces when it sends.
			if (op && state_.HasCardinality(table) && (on_scan || op != &input) &&
			    state_.Lineage().ReceiveCTEPredicate(table, condition, true)) {
				changed.insert(table);
			}
		}, &forwarded);
		for (auto table : changed) {
			auto *op = table_operator_manager.GetTableOperator(table);
			if (executor_.IsMaterialized(*op)) {
				executor_.Remove(*op);
			}
			estimator_->ReleaseSample(*op);
			vector<DirectFilterInfo> direct;
			for (auto &filter : cascade_filters_[table]) {
				if (filter.probe) {
					direct.push_back({filter.bindings, filter.probe});
				}
			}
			auto estimate = estimator_->Estimate(*op, direct);
			state_.SetFilterTime(table, estimator_->FilterTimeMS());
			state_.UpdateCardinality(table, estimate, config.excitation_threshold);
		}
	}
}

void ExcitationGraphManager::UpdateNeighborCardinalities(const vector<shared_ptr<GraphEdge>> &candidates) {
	unordered_set<idx_t> seen_neighbors;
	for (auto &edge : candidates) {
		idx_t neighbor_id = edge->destination;
		if (!seen_neighbors.insert(neighbor_id).second) {
			continue;
		}
		if (!state_.HasCardinality(neighbor_id)) {
			continue;
		}
		auto &dest_filters = cascade_filters_[neighbor_id];
		vector<pair<vector<ColumnBinding>, LineageTracker::Snapshot>> received;
		for (auto &filter : dest_filters) {
			if (!filter.lineage_recorded) {
				received.emplace_back(filter.bindings, filter.acceptance);
				filter.lineage_recorded = true;
			}
		}
		if (table_operator_manager.IsRuntimeCTEInput(neighbor_id)) {
			state_.Lineage().ReceiveFilters(neighbor_id, received, false);
			state_.AddDependency(neighbor_id, edge->source);
			continue;
		}
		auto prior_card = state_.Cardinality(neighbor_id);

		auto *dest_op = table_operator_manager.GetTableOperator(neighbor_id);
		if (!dest_op) {
			continue;
		}
		vector<DirectFilterInfo> direct_filters;
		direct_filters.reserve(dest_filters.size());
		for (auto &dest_filter : dest_filters) {
			if (dest_filter.probe) {
				direct_filters.push_back({dest_filter.bindings, dest_filter.probe});
			}
		}

		auto *dest_scanner = executor_.Find(*dest_op);
		double current_card = dest_scanner && dest_scanner->IsMaterialized()
		                          ? static_cast<double>(estimator_->Estimate(*dest_scanner, direct_filters))
		                          : static_cast<double>(estimator_->Estimate(*dest_op, direct_filters));

		state_.SetFilterTime(neighbor_id, estimator_->FilterTimeMS());
		state_.AddDependency(neighbor_id, edge->source);

		auto last_card = state_.Baseline(neighbor_id);
		state_.Lineage().ReceiveFilters(neighbor_id, received, current_card < prior_card);
		bool reactivated = state_.UpdateCardinality(neighbor_id, current_card, config.excitation_threshold);
		if (ClientConfig::GetConfig(context).enable_profiler || config.log_transfer_steps) {
			auto dest_name = TableOperatorManager::GetTableName(*dest_op);
			std::cerr << "  [Bloom-Estimate] dest=[" << neighbor_id << "] name=" << dest_name
			          << " prior=" << static_cast<idx_t>(prior_card) << " baseline=" << static_cast<idx_t>(last_card)
			          << " filter_ms=" << state_.FilterTime(neighbor_id)
			          << " estimate=" << static_cast<idx_t>(current_card)
			          << " decision_boundary=" << static_cast<idx_t>(last_card * config.excitation_threshold)
			          << " filters=" << direct_filters.size() << " source=" << (dest_scanner ? "materialized" : "base")
			          << " reactivate=" << (reactivated ? 1 : 0) << '\n';
		}
	}
}

void ExcitationGraphManager::PropagateZeroCardinality(idx_t table_id, const vector<shared_ptr<GraphEdge>> &candidates) {
	unordered_set<idx_t> seen_neighbors;

	for (auto &edge : candidates) {
		idx_t neighbor_id = edge->destination;
		if (!seen_neighbors.insert(neighbor_id).second) {
			continue;
		}

		if (!state_.HasCardinality(neighbor_id) || state_.Cardinality(neighbor_id) == 0.0 ||
		    table_operator_manager.IsRuntimeCTEInput(neighbor_id)) {
			continue;
		}

		state_.MarkZero(neighbor_id);

		state_.AddDependency(neighbor_id, table_id);
		// A sampled zero only affects scheduling. Keep exact incoming filters
		// for finalization, which can verify an empty materialized scan.
	}
}

void ExcitationGraphManager::ResumeCTE(MaterializedCTELifter &lifter, MaterializedCTELifter::PendingCTE &group,
                                       idx_t round, bool log) {
	vector<ScanTransferFilter> filters;
	for (auto *scan : group.scans) {
		for (auto &filter : cascade_filters_[scan->table_index.index]) {
			filters.push_back({filter.bindings, filter.filter});
		}
	}
	lifter.Materialize(group, filters);
	for (auto *scan : group.scans) {
		auto id = scan->table_index.index;
		auto &vertex = *table_operator_manager.GetTableOperator(id);
		table_operator_manager.ResumeCTEInput(id);
		executor_.Register(vertex);
		vector<pair<vector<ColumnBinding>, LineageTracker::Snapshot>> received;
		auto &incoming = cascade_filters_[id];
		for (auto &filter : incoming) {
			executor_.AttachFilterToScanner(vertex, filter.bindings, filter.filter, filter.lineage.StableHash());
			received.emplace_back(filter.bindings, filter.acceptance);
			filter.lineage_recorded = true;
		}
		if (!received.empty()) {
			state_.Lineage().ReceiveFilters(id, received, true);
		}
		auto rows = scan->collection->Count();
		auto estimated = &vertex == scan ? rows : estimator_->Estimate(vertex);
		state_.AddTable(id, estimated, rows, true);
		state_.SetFilterTime(id, &vertex == scan ? 0 : estimator_->FilterTimeMS());
		if (log) {
			std::cerr << "[CTE-Resume] node=" << id << " rows=" << rows << " after_outer_round=" << round
			          << " incoming=" << incoming.size() << '\n';
		}
	}
}

void ExcitationGraphManager::ExecuteTransfer(MaterializedCTELifter &lifter) {
	vector<MaterializedCTELifter::PendingCTE *> waiting;
	for (auto &group : lifter.Pending()) {
		bool visible = true;
		for (auto *scan : group.scans) {
			auto id = scan->table_index.index;
			auto *leaf = table_operator_manager.GetTableOperator(id);
			while (leaf && leaf->type == LogicalOperatorType::LOGICAL_FILTER) {
				leaf = leaf->children.front().get();
			}
			if (leaf != scan || protected_tables_.count(id)) {
				visible = false;
				break;
			}
		}
		if (!visible) {
			lifter.Materialize(group, {});
			continue;
		}
		for (auto *scan : group.scans) {
			table_operator_manager.SuspendCTEInput(scan->table_index.index);
		}
		waiting.push_back(&group);
	}
	result_transfer_steps.clear();
	execution_history_.clear();
	execution_action_count_ = 0;
	execution_round_count_ = 0;
	filter_memory_used_ = 0;
	accounted_filters_.clear();
	execution_memory_used_ = 0;
	execution_collections_.clear();
	execution_filters_.clear();
	materialized_source_count_ = 0;
	memory_stopped_ = false;
	executor_.Clear();
	cascade_filters_.clear();
	row_id_filters_.clear();
	direct_filters_.clear();
	acceptance_lineage_.clear();

	bool bloom_diagnostic_log = ClientConfig::GetConfig(context).enable_profiler || config.log_transfer_steps;
	bool bloom_structured_log = BloomStructuredLoggingEnabled(context);
	bool bloom_timing = bloom_diagnostic_log || bloom_structured_log;

	// Per-phase wall-clock accounting, printed with the transfer log. All
	// timestamps are taken only when logging is enabled.
	using SteadyClock = std::chrono::steady_clock;
	auto elapsed_ms = [](SteadyClock::time_point a, SteadyClock::time_point b) {
		return std::chrono::duration_cast<std::chrono::duration<double, std::milli>>(b - a).count();
	};
	double init_ms = 0, mat_ms = 0, bf_ms = 0, est_ms = 0, finalize_ms = 0;

	auto t_init = bloom_timing ? SteadyClock::now() : SteadyClock::time_point {};
	InitializeMemoryBudget();
	auto estimated_sample_memory = EstimateInitialSampleMemory();
	if (bloom_structured_log) {
		LogBloomStarted(context, config.sampling.mode == RPTSamplingMode::PREPARED ? "prepared" : "instant",
		                config.excitation_mode == RPTExcitationMode::TABLE_SIZE ? "table_size" : "join_key_ndv",
		                config.sampling.target_rows, estimated_sample_memory, memory_budget_);
	}
	if (memory_budget_ == 0 || !FitsMemoryBudget(0, estimated_sample_memory)) {
		StopForMemory("sample_admission", estimated_sample_memory, 0);
		return;
	}
	InitEstimator();
	InitializeWorkingSet();
	auto sampled_memory = estimator_->MemoryUsage();
	if (!FitsMemoryBudget(sampled_memory, 0)) {
		StopForMemory("sample_actual", 0, sampled_memory);
		return;
	}
	if (bloom_timing) {
		init_ms = elapsed_ms(t_init, SteadyClock::now());
	}

	if (bloom_diagnostic_log) {
		std::cerr << "[Bloom-SamplingConfig] mode="
		          << (config.sampling.mode == RPTSamplingMode::PREPARED ? "prepared" : "instant")
		          << " target_rows=" << config.sampling.target_rows;
		if (config.sampling.mode == RPTSamplingMode::INSTANT) {
			std::cerr << " access="
			          << (config.sampling.instant_access == RPTInstantAccessMode::SCATTERED ? "scattered" : "block")
			          << " consistency=" << (config.sampling.instant_snapshot ? "snapshot" : "storage_direct")
			          << " access_points=" << config.sampling.instant_access_points
			          << " rows_per_access=" << config.sampling.instant_rows_per_access
			          << " block_windows=" << config.sampling.instant_block_windows
			          << " parquet_row_groups=" << config.sampling.instant_parquet_row_groups
			          << " seed=" << config.sampling.seed;
		}
		std::cerr << " excitation="
		          << (config.excitation_mode == RPTExcitationMode::TABLE_SIZE ? "table_size" : "join_key_ndv");
		if (config.excitation_mode == RPTExcitationMode::JOIN_KEY_NDV) {
			std::cerr << " exact_domains=" << equality_domains_.TrackedDomainCount();
		}
		std::cerr << '\n';
		std::cerr << "[Bloom-Excitation] === Initial table cardinalities ===" << '\n';
		vector<idx_t> table_ids;
		table_ids.reserve(state_.Cardinalities().size());
		for (auto &entry : state_.Cardinalities()) {
			table_ids.push_back(entry.first);
		}
		std::sort(table_ids.begin(), table_ids.end());
		for (auto tid : table_ids) {
			auto cardinality = state_.Cardinality(tid);
			auto *op = table_operator_manager.GetTableOperator(tid);
			std::string name = op ? TableOperatorManager::GetTableName(*op) : "?";
			bool active = state_.IsActive(tid);
			std::cerr << "  [" << tid << "] " << name << "  card=" << static_cast<idx_t>(cardinality)
			          << "  baseline=" << static_cast<idx_t>(state_.Baseline(tid))
			          << "  filter_ms=" << state_.FilterTime(tid)
			          << "  score=" << state_.SchedulingScore(tid, config.sampling.filter_cost_rows_per_ms)
			          << (active ? "  ACTIVE" : "") << '\n';
		}
		std::cerr << "[Bloom-Excitation] active_nodes count: " << state_.ActiveTableCount() << '\n';
	}

	idx_t excitation_round = 0;
	idx_t structured_transfer_count = 0;
	std::stringstream execution_history;

	// Main adaptive-excitation loop:
	// 1. pick the smallest active source table A
	// 2. determine which outgoing edges from A still carry new information
	// 3. materialize A with its received filters
	// 4. build/apply A's outgoing filters to the destination tables B
	// 5. re-estimate each affected B after those filters are attached
	idx_t next_cte = 0;
	while (state_.HasActiveTables() || next_cte < waiting.size()) {
		if (!state_.HasActiveTables()) {
			ResumeCTE(lifter, *waiting[next_cte++], excitation_round, bloom_diagnostic_log);
		}
		idx_t table_id = state_.PopSmallestActiveTable(config.sampling.filter_cost_rows_per_ms);

		excitation_round++;
		if (bloom_diagnostic_log) {
			execution_history << "R" << excitation_round << ":S" << table_id;
		}
		if (bloom_diagnostic_log) {
			auto *src_op = table_operator_manager.GetTableOperator(table_id);
			std::string src_name = src_op ? TableOperatorManager::GetTableName(*src_op) : "?";
			std::cerr << "[Bloom-Excitation] --- Round " << excitation_round << ": source=[" << table_id << "] "
			          << src_name << "  card=" << static_cast<idx_t>(state_.Cardinality(table_id))
			          << "  filter_ms=" << state_.FilterTime(table_id)
			          << "  score=" << state_.SchedulingScore(table_id, config.sampling.filter_cost_rows_per_ms)
			          << "  remaining_active=" << state_.ActiveTableCount() << '\n';
		}

		if (topn_receivers_.count(table_id)) {
			if (bloom_diagnostic_log) {
				execution_history << ":topn_scan;";
			}
			continue;
		}
		auto informative_candidates = CollectOutgoingEdges(table_id);
		auto *source_op = table_operator_manager.GetTableOperator(table_id);
		if (!source_op) {
			continue;
		}
		// An exact empty terminal can retire the whole opposite CTE, including
		// its producer. A sparse estimate only schedules the scan for verification.
		const bool verify_terminal = informative_candidates.empty() && source_op->type == LogicalOperatorType::LOGICAL_GET &&
		    !executor_.IsMaterialized(*source_op) && !cascade_filters_[table_id].empty() &&
		    state_.Cardinality(table_id) * config.sampling.target_rows <= ComputeBaseTableRows(*source_op) &&
		    std::any_of(neighbor_matrix.at(table_id).begin(), neighbor_matrix.at(table_id).end(),
		                [&](const auto &neighbor) { return table_operator_manager.IsRuntimeCTEInput(neighbor.first); });
		if (informative_candidates.empty() && !verify_terminal) {
			if (bloom_diagnostic_log) {
				execution_history << ":no_edges;";
			}
			continue;
		}

		if (!verify_terminal && state_.Cardinality(table_id) == 0.0) {
			if (bloom_diagnostic_log) {
				execution_history << ":zero{";
				for (auto &edge : informative_candidates) {
					AppendEdgeSignature(execution_history, table_id, *edge);
					execution_action_count_++;
				}
				execution_history << "};";
			}
			TransferStep step;
			step.id = state_.NextStepId();
			step.table = table_operator_manager.GetTableOperator(table_id);
			step.depends_on = state_.Dependencies(table_id);
			step.create_bf = informative_candidates;

			unordered_map<idx_t, idx_t> destination_rows_before;
			if (bloom_structured_log) {
				for (auto &edge : informative_candidates) {
					destination_rows_before.emplace(edge->destination,
					                                static_cast<idx_t>(state_.Cardinality(edge->destination)));
				}
			}
			PropagateZeroCardinality(table_id, informative_candidates);
			if (bloom_structured_log) {
				auto *source_op = table_operator_manager.GetTableOperator(table_id);
				auto source_name = source_op ? TableOperatorManager::GetTableName(*source_op) : string("?");
				for (auto &edge : informative_candidates) {
					auto *destination_op = table_operator_manager.GetTableOperator(edge->destination);
					auto destination_name =
					    destination_op ? TableOperatorManager::GetTableName(*destination_op) : string("?");
					LogBloomTransfer(context, excitation_round, step.id, table_id, source_name, edge->destination,
					                 destination_name, 0, destination_rows_before.at(edge->destination), 0,
					                 edge->source_columns.size(), false, 0);
					structured_transfer_count++;
				}
			}
			result_transfer_steps.push_back(std::move(step));
			continue;
		}

		auto retained_memory = RetainedMemoryUsage();
		idx_t requested_memory = 0;
		if (!executor_.IsMaterialized(*source_op)) {
			auto input_rows = MaxValue<idx_t>(ComputeBaseTableRows(*source_op), source_op->estimated_cardinality);
			auto write_rows = static_cast<idx_t>(state_.Cardinality(table_id));
			// The scheduler estimates using all transfer filters. If any of those
			// only run after collection, estimate again with just the filters on the scan.
			auto *scan = ScannerFilterSet::GetPushdownScan(*source_op);
			vector<DirectFilterInfo> pushed;
			bool has_residual = false;
			for (auto &filter : cascade_filters_[table_id]) {
				if (!filter.probe) {
					continue;
				}
				if (scan && ScannerFilterSet::CanPushdown(*scan, filter.bindings)) {
					pushed.push_back({filter.bindings, filter.probe});
				} else {
					has_residual = true;
				}
			}
			if (has_residual) {
				write_rows = estimator_->Estimate(*source_op, pushed);
			}
			auto rows = MinValue(input_rows, SaturatingMultiply(write_rows, 2));
			requested_memory = EstimateCollectionMemory(rows, source_op->types);
			if (!FitsMemoryBudget(retained_memory, requested_memory)) {
				StopForMemory("materialize_admission", requested_memory, retained_memory);
				break;
			}
		}

		// Grow the reservation if actual collection allocations exceed the estimate.
		// Sink workers serialize this callback when their collections grow.
		idx_t reserved = requested_memory;
		idx_t denied = 0;
		auto reserve_collection = [&](idx_t allocated) {
			if (allocated <= reserved) {
				return true;
			}
			auto required = SaturatingAdd(retained_memory, allocated);
			if (required <= memory_budget_) {
				ResizeMemoryReservation(required);
				if (memory_state_->GetReservation() >= required) {
					reserved = allocated;
					return true;
				}
			}
			denied = allocated;
			return false;
		};
		auto t_mat = bloom_timing ? SteadyClock::now() : SteadyClock::time_point {};
		PrepareSourceTable(table_id, reserve_collection);
		if (denied) {
			// The collector stopped early. Never build a filter over partial data.
			executor_.Remove(*source_op);
			StopForMemory("materialize_growth", denied, RetainedMemoryUsage());
			break;
		}
		double round_mat = bloom_timing ? elapsed_ms(t_mat, SteadyClock::now()) : 0;
		auto estimated_source_card = state_.Cardinality(table_id);
		mat_ms += round_mat;
		auto *source_scanner = executor_.Find(*source_op);
		if (verify_terminal) {
			materialized_source_count_++;
			continue;
		}
		// A complete, empty collection is an exact zero. Reuse the zero
		// propagation path unless a CTE reference needs a per-consumer filter.
		if (source_scanner && source_scanner->IsMaterialized() && source_scanner->Count() == 0 &&
		    std::none_of(informative_candidates.begin(), informative_candidates.end(), [&](const auto &edge) {
			    return table_operator_manager.IsRuntimeCTEInput(edge->destination);
		    })) {
			materialized_source_count_++;
			state_.MarkZero(table_id);
			continue;
		}
		// The current collection is already part of retained memory. Only
		// Compact() needs another collection, and only while filters remain.
		auto compaction_memory = source_scanner && source_scanner->NeedsCompaction() && source_scanner->GetData()
		                             ? source_scanner->GetData()->AllocationSize()
		                             : 0;
		idx_t persistent_filter_memory = 0, temporary_filter_memory = 0;
		if (source_scanner) {
			EstimateFilterMemory(source_scanner->Count(), informative_candidates, persistent_filter_memory,
			                     temporary_filter_memory);
		}
		retained_memory = RetainedMemoryUsage();
		requested_memory = SaturatingAdd(compaction_memory, persistent_filter_memory);
		requested_memory = SaturatingAdd(requested_memory, temporary_filter_memory);
		if (!FitsMemoryBudget(retained_memory, requested_memory)) {
			executor_.Remove(*source_op);
			StopForMemory("filter_admission", requested_memory, RetainedMemoryUsage());
			break;
		}
		materialized_source_count_++;
		if (bloom_diagnostic_log && source_op) {
			std::cerr << "  [Bloom-Materialized] source=[" << table_id
			          << "] name=" << TableOperatorManager::GetTableName(*source_op)
			          << " estimated=" << static_cast<idx_t>(estimated_source_card)
			          << " actual=" << (source_scanner ? source_scanner->Count() : 0) << '\n';
		}

		TransferStep step;
		step.id = state_.NextStepId();
		step.table = source_op;
		step.depends_on = state_.Dependencies(table_id);

		auto t_bf = bloom_timing ? SteadyClock::now() : SteadyClock::time_point {};
		auto effective_candidates = ActivateTables(table_id, informative_candidates);
		// Compare future estimates against the rows actually used to build the filter.
		// A cache hit can leave pending filters unapplied to the stored collection.
		auto exact_count = source_scanner && source_scanner->IsMaterialized() && !source_scanner->NeedsCompaction();
		state_.CommitBaseline(table_id, exact_count ? source_scanner->Count() : estimated_source_card);
		double round_bf = bloom_timing ? elapsed_ms(t_bf, SteadyClock::now()) : 0;
		bf_ms += round_bf;
		if (effective_candidates.empty()) {
			if (bloom_diagnostic_log) {
				execution_history << ":materialized_no_effective;";
			}
			if (bloom_diagnostic_log) {
				std::cerr << "    [timing] materialize=" << round_mat << "ms build_bf=" << round_bf << "ms" << '\n';
			}
			continue;
		}
		step.create_bf = effective_candidates;
		if (bloom_diagnostic_log) {
			execution_history << ":actions{";
			for (auto &edge : effective_candidates) {
				AppendEdgeSignature(execution_history, table_id, *edge);
				execution_action_count_++;
			}
			execution_history << "};";
		}

		unordered_map<idx_t, idx_t> destination_rows_before;
		if (bloom_structured_log) {
			for (auto &edge : effective_candidates) {
				destination_rows_before.emplace(edge->destination,
				                                static_cast<idx_t>(state_.Cardinality(edge->destination)));
			}
		}
		auto t_est = bloom_timing ? SteadyClock::now() : SteadyClock::time_point {};
		auto source_rows = source_scanner ? source_scanner->Count() : 0;
		UpdateNeighborCardinalities(effective_candidates);
		ForwardCTEFilters(effective_candidates);
		double round_est = bloom_timing ? elapsed_ms(t_est, SteadyClock::now()) : 0;
		est_ms += round_est;
		if (bloom_structured_log) {
			auto source_name = TableOperatorManager::GetTableName(*source_op);
			for (auto &edge : effective_candidates) {
				auto *destination_op = table_operator_manager.GetTableOperator(edge->destination);
				auto destination_name =
				    destination_op ? TableOperatorManager::GetTableName(*destination_op) : string("?");
				LogBloomTransfer(context, excitation_round, step.id, table_id, source_name, edge->destination,
				                 destination_name, source_rows, destination_rows_before.at(edge->destination),
				                 static_cast<idx_t>(state_.Cardinality(edge->destination)), edge->source_columns.size(),
				                 state_.IsActive(edge->destination), round_mat + round_bf + round_est);
				structured_transfer_count++;
			}
		}
		if (bloom_diagnostic_log) {
			std::cerr << "    [timing] materialize=" << round_mat << "ms build_bf=" << round_bf
			          << "ms re_estimate=" << round_est << "ms" << '\n';
		}

		if (bloom_diagnostic_log) {
			for (auto &edge : effective_candidates) {
				auto *dest_op = table_operator_manager.GetTableOperator(edge->destination);
				std::string dest_name = dest_op ? TableOperatorManager::GetTableName(*dest_op) : "?";
				bool reactivated = state_.IsActive(edge->destination);
				std::cerr << "    -> [" << edge->destination << "] " << dest_name
				          << "  card=" << static_cast<idx_t>(state_.Cardinality(edge->destination))
				          << (reactivated ? "  RE-ACTIVATED" : "") << '\n';
			}
		}

		result_transfer_steps.push_back(std::move(step));
	}
	if (bloom_diagnostic_log) {
		execution_history_ = execution_history.str();
		execution_round_count_ = excitation_round;
	}
	if (memory_stopped_ && materialized_source_count_ == 0) {
		return;
	}

	auto t_fin = bloom_timing ? SteadyClock::now() : SteadyClock::time_point {};
	GenerateJoinStageExecutionPlan();
	if (bloom_timing) {
		finalize_ms = elapsed_ms(t_fin, SteadyClock::now());
	}
	if (bloom_diagnostic_log) {
		std::cerr << "[Bloom-Timing] init_estimates=" << init_ms << "ms materialize=" << mat_ms
		          << "ms build_bf=" << bf_ms << "ms re_estimate=" << est_ms << "ms finalize=" << finalize_ms
		          << "ms total=" << (init_ms + mat_ms + bf_ms + est_ms + finalize_ms) << "ms" << '\n';
	}
	if (bloom_structured_log) {
		LogBloomTransferCompleted(context, memory_stopped_, excitation_round, structured_transfer_count,
		                          materialized_source_count_, RetainedMemoryUsage(), memory_budget_, init_ms, mat_ms,
		                          bf_ms, est_ms, finalize_ms);
	}
}

} // namespace duckdb
