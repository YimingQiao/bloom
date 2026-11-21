#include "predicate_transfer/transfer_plan/excitation_graph/excitation_graph_manager.hpp"
#include "predicate_transfer/table_operator_manager.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"

#include <algorithm>
#include <iostream>
#include <limits>
#include <numeric>
#include <sstream>

namespace duckdb {

static const char *DomainObservationName(EqualityDomainTracker::ObservationKind kind) {
	switch (kind) {
	case EqualityDomainTracker::ObservationKind::UNTRACKED:
		return "untracked";
	case EqualityDomainTracker::ObservationKind::INITIALIZED:
		return "initialized";
	case EqualityDomainTracker::ObservationKind::SHRUNK:
		return "shrunk";
	case EqualityDomainTracker::ObservationKind::UNCHANGED:
		return "unchanged";
	case EqualityDomainTracker::ObservationKind::UNCONTAINED:
		return "uncontained";
	}
	D_ASSERT(false);
	return "unknown";
}

static bool IsDirectColumnDataGet(const LogicalOperator &op) {
	auto *leaf = &op;
	while (leaf->type == LogicalOperatorType::LOGICAL_FILTER && leaf->children.size() == 1) {
		leaf = leaf->children[0].get();
	}
	return leaf->type == LogicalOperatorType::LOGICAL_CHUNK_GET;
}

idx_t ExcitationGraphManager::ComputeBaseTableRowIdSpan(const LogicalOperator &op) const {
	const LogicalOperator *leaf = &op;
	while (leaf->type != LogicalOperatorType::LOGICAL_GET && !leaf->children.empty()) {
		leaf = leaf->children[0].get();
	}
	if (leaf->type != LogicalOperatorType::LOGICAL_GET) {
		return ComputeBaseTableRows(op);
	}
	auto table = leaf->Cast<LogicalGet>().GetTable();
	if (!table) {
		return ComputeBaseTableRows(op);
	}
	auto &storage = table->GetStorage();
	auto &transaction = DuckTransaction::Get(context, storage.GetAttached());
	if (LocalStorage::Get(transaction).Find(storage)) {
		// Transaction-local row IDs live in a disjoint high range. Mixing them
		// with committed row IDs would require a prohibitively sparse bitmap;
		// force the finalization admission to use the original scan instead.
		return std::numeric_limits<idx_t>::max();
	}
	return MaxValue(storage.GetTotalRows(), storage.GetNextRowId());
}

void ExcitationGraphManager::GenerateJoinStageExecutionPlan() {
	for (auto &entry : table_operator_manager.GetAllTableOperators()) {
		const auto table_id = entry.first;
		auto *op = &entry.second.get();
		auto *scanner = executor_.Find(*op);
		auto filters = cascade_filters_.find(table_id);
		const bool has_filters = filters != cascade_filters_.end() && !filters->second.empty();
		// A sender can already have evaluated an expensive local predicate.
		// Its pruned rows need the same payload fetch or bitmap as a receiver.
		if (!has_filters && !(op->type == LogicalOperatorType::LOGICAL_FILTER && scanner &&
		                      scanner->IsMaterialized() && scanner->IsPruned())) {
			continue;
		}

		if (scanner && scanner->IsMaterialized()) {
			// Materialized destinations finish the join stage with a row-id
			// bitmap over their fully filtered in-memory data. The executor
			// compacts any still-pending BFs first.
			// Existing data is already retained. Compact() allocates one additional
			// collection only when a native expression or Bloom filter is pending.
			auto compaction_memory =
			    scanner->NeedsCompaction() && scanner->GetData() ? scanner->GetData()->AllocationSize() : 0;
			idx_t bitmap_memory = 0;
			idx_t row_id_scan_memory = 0;
			if (scanner->IsPruned()) {
				auto row_id_span = ComputeBaseTableRowIdSpan(*op);
				auto bitmap_words = SaturatingAdd(row_id_span, 63) / 64;
				bitmap_memory = SaturatingAdd(SaturatingMultiply(bitmap_words, sizeof(uint64_t)), 64);
				// Finalization scans the in-memory row IDs twice and only retains a
				// min/max pair per task before constructing the bitmap.
				row_id_scan_memory = SaturatingMultiply(TaskScheduler::GetScheduler(context).NumberOfThreads(),
				                                        sizeof(int64_t) * 2 + 64);
			}
			auto requested = SaturatingAdd(compaction_memory, bitmap_memory);
			requested = SaturatingAdd(requested, row_id_scan_memory);
			auto retained = RetainedMemoryUsage();
			if (FitsMemoryBudget(retained, requested)) {
				scanner->Compact();
				if (scanner->IsPruned()) {
					// Keep the compact keys alive until the full collection is ready.
					auto compacted_memory = RetainedMemoryUsage();
					auto bitmap_bytes = SaturatingAdd(bitmap_memory, row_id_scan_memory);
					auto reserve_fetch = [&](idx_t bytes) {
						return FitsMemoryBudget(compacted_memory, MaxValue(bytes, bitmap_bytes));
					};
					if (scanner->TryFetchDeferred(reserve_fetch)) {
						continue;
					}
				}
				auto bitmap = executor_.FinalizeRowIDBitmap(*op);
				if (bitmap) {
					row_id_filters_[table_id] = bitmap;
					AccountFilterMemory(bitmap);
				}
				// A full-width materialization is the final scan even without a
				// row-id bitmap. A pruned one needs the bitmap; if it could not be
				// built, forward its transfer filters to the original scan.
				if (!scanner->IsPruned() || bitmap) {
					continue;
				}
			} else {
				if (ClientConfig::GetConfig(context).enable_profiler || config.log_transfer_steps) {
					std::cerr << "[Bloom-Memory] finalization skipped table=" << table_id << " requested=" << requested
					          << " retained=" << retained << " budget=" << memory_budget_ << '\n';
				}
				if (!scanner->IsPruned()) {
					continue;
				}
			}
		}

		if (!has_filters) {
			continue;
		}
		auto &cascade_filters = filters->second;
		// Keep the tuple intact: single keys can be pushed into the scan, while
		// composite filters probe the scan output before it reaches the join.
		auto &direct = direct_filters_[table_id];
		direct.reserve(cascade_filters.size());
		for (auto &cf : cascade_filters) {
			direct.push_back({cf.bindings, cf.filter});
		}
	}
}

TableTransferResult ExcitationGraphManager::GetTableResult(idx_t table_id, LogicalOperator &op) {
	// EmptyResult must come from ground truth, not an estimate: a flooding
	// cardinality of 0 can be a false zero (the estimation BF is built from the
	// source table's *sample*, so it has false negatives and can wrongly empty a
	// non-empty join). Only a materialized scanner with Count()==0 below, or a
	// pushed filter that empties the scan at execution, may drop all rows.
	// A direct CHUNK_GET is already an in-memory DuckDB table. Leave its owning
	// node intact while the scanner still borrows that collection. If pending
	// filters caused Compact() to create a Bloom-owned replacement, the normal
	// MemoryScan path below is safe and reuses the filtered data.
	auto *scanner = executor_.Find(op);
	if (IsDirectColumnDataGet(op) && (!scanner || !executor_.OwnsMaterializedData(op))) {
		return {TableTransferResult::Kind::DefaultScan, nullptr, nullptr, nullptr, false};
	}

	if (scanner && scanner->IsMaterialized()) {
		if (scanner->Count() == 0) {
			return {TableTransferResult::Kind::Empty, nullptr, nullptr, nullptr, false};
		}
		if (!scanner->IsPruned()) {
			return {TableTransferResult::Kind::MemoryScan, scanner, nullptr, nullptr,
			        executor_.OwnsMaterializedData(op)};
		}
		// Pruned scanner falls back to disk scan with injected filters.
	}

	shared_ptr<RPTFilter> rid;
	auto rid_it = row_id_filters_.find(table_id);
	if (rid_it != row_id_filters_.end()) {
		rid = rid_it->second;
	}
	const vector<ScanTransferFilter> *df = nullptr;
	auto df_it = direct_filters_.find(table_id);
	if (df_it != direct_filters_.end()) {
		df = &df_it->second;
	}
	return {TableTransferResult::Kind::DefaultScan, nullptr, std::move(rid), df, false};
}

//===--------------------------------------------------------------------===//
// ExcitationGraphManager — Materialization helpers
//===--------------------------------------------------------------------===//

void ExcitationGraphManager::PrepareSourceTable(idx_t source_table_id,
                                                const std::function<bool(idx_t)> &reserve_collection) {
	auto *op = table_operator_manager.GetTableOperator(source_table_id);
	if (!op) {
		return;
	}
	if (executor_.IsMaterialized(*op)) {
		return;
	}
	// Register up front so AttachFilterToScanner below can see the scanner.
	executor_.Register(*op);

	// Collect required columns: all join keys (outgoing + incoming) +
	// incoming cascade filter keys.
	column_binding_set_t required;

	auto nm_it = neighbor_matrix.find(source_table_id);
	if (nm_it != neighbor_matrix.end()) {
		for (auto &[neighbor_id, edges] : nm_it->second) {
			for (auto &edge : edges) {
				for (auto &b : edge.left_bindings) {
					required.insert(b);
				}
			}
		}
	}
	for (auto &[src_id, edges] : state_.Incoming(source_table_id)) {
		for (auto *edge : edges) {
			for (auto &b : edge->right_bindings) {
				required.insert(b);
			}
		}
	}

	// Incoming cascade filters: add required columns and attach to the
	// (possibly-already-registered) scanner so InjectTableFilters can push
	// single-column filters into the underlying GET at Materialize() time.
	auto bf_it = cascade_filters_.find(source_table_id);
	if (bf_it != cascade_filters_.end()) {
		for (auto &acc : bf_it->second) {
			for (auto &b : acc.bindings) {
				required.insert(b);
			}
			executor_.AttachFilterToScanner(*op, acc.bindings, acc.filter);
		}
	}

	optional_idx estimated_rows;
	if (state_.HasCardinality(source_table_id)) {
		estimated_rows = static_cast<idx_t>(state_.Cardinality(source_table_id));
	}
	executor_.EnsureMaterialized(*op, required, estimated_rows, reserve_collection);
	estimator_->Forget(*op);
}

vector<shared_ptr<GraphEdge>> ExcitationGraphManager::ActivateTables(idx_t source_table_id,
                                                                     const vector<shared_ptr<GraphEdge>> &edges) {
	struct PreparedActivation {
		shared_ptr<GraphEdge> edge;
		vector<ColumnBinding> sorted_src;
		vector<ColumnBinding> sorted_dst;
		vector<LogicalType> sorted_types;
		LineageTracker::Snapshot snapshot;
		shared_ptr<RPTFilter> filter;
		idx_t build_index = DConstants::INVALID_INDEX;
		bool cache_hit = false;
	};

	vector<PreparedActivation> prepared;
	prepared.reserve(edges.size());
	vector<TransferExecutor::FilterBuildSpec> build_specs;

	for (auto &edge : edges) {
		D_ASSERT(!edge->source_columns.empty());
		D_ASSERT(edge->source_columns.size() == edge->dest_columns.size());
		PreparedActivation activation;
		activation.edge = edge;
		vector<idx_t> order(edge->source_columns.size());
		std::iota(order.begin(), order.end(), idx_t {0});
		std::sort(order.begin(), order.end(), [&](idx_t a, idx_t b) {
			const auto &left = edge->source_columns[a];
			const auto &right = edge->source_columns[b];
			return left.table_index.index == right.table_index.index ? left.column_index < right.column_index
			                                                         : left.table_index.index < right.table_index.index;
		});
		for (auto index : order) {
			activation.sorted_src.push_back(edge->source_columns[index]);
			activation.sorted_dst.push_back(edge->dest_columns[index]);
			activation.sorted_types.push_back(edge->return_types[index]);
		}
		const bool track_exact_domain =
		    config.excitation_mode == RPTExcitationMode::JOIN_KEY_NDV && activation.sorted_src.size() == 1 &&
		    activation.sorted_dst.size() == 1 &&
		    equality_domains_.Tracks(activation.sorted_src.front(), activation.sorted_dst.front());
		activation.snapshot = state_.Lineage().MakeSnapshot(activation.sorted_src);
		if (config.enable_filter_cache) {
			activation.filter = filter_cache_.Lookup(activation.snapshot);
			activation.cache_hit = activation.filter != nullptr;
		}
		if (!activation.filter) {
			for (idx_t existing = 0; existing < build_specs.size(); existing++) {
				if (build_specs[existing].key_bindings == activation.sorted_src &&
				    build_specs[existing].key_types == activation.sorted_types) {
					activation.build_index = existing;
					build_specs[existing].track_exact_domain |= track_exact_domain;
					break;
				}
			}
			if (activation.build_index == DConstants::INVALID_INDEX) {
				activation.build_index = build_specs.size();
				build_specs.push_back({activation.sorted_src, activation.sorted_types, track_exact_domain});
			}
		}
		prepared.push_back(std::move(activation));
	}

	vector<shared_ptr<RPTFilter>> built_filters;
	auto *source_op = table_operator_manager.GetTableOperator(source_table_id);
	if (source_op && !build_specs.empty()) {
		built_filters = executor_.BuildTransferFilters(*source_op, build_specs);
		for (auto &filter : built_filters) {
			AccountFilterMemory(filter);
		}
	}

	vector<shared_ptr<GraphEdge>> effective;
	for (auto &activation : prepared) {
		if (!activation.filter && activation.build_index < built_filters.size()) {
			activation.filter = built_filters[activation.build_index];
			if (activation.filter && config.enable_filter_cache) {
				filter_cache_.Insert(activation.snapshot, activation.filter);
			}
		}
		if (ClientConfig::GetConfig(context).enable_profiler || config.log_transfer_steps) {
			std::stringstream cols;
			cols << "(";
			for (idx_t i = 0; i < activation.sorted_src.size(); i++) {
				if (i) {
					cols << ",";
				}
				cols << activation.sorted_src[i].table_index.index << "." << activation.sorted_src[i].column_index;
			}
			cols << ")";
			std::cerr << "    [RPTFilterCache " << (activation.cache_hit ? "HIT " : "MISS") << "] src=["
			          << source_table_id << "] cols=" << cols.str() << " → dest=[" << activation.edge->destination
			          << "]" << '\n';
		}
		if (!activation.filter) {
			continue;
		}

		EqualityDomainTracker::Observation domain_observation;
		if (config.excitation_mode == RPTExcitationMode::JOIN_KEY_NDV && activation.sorted_src.size() == 1 &&
		    activation.sorted_dst.size() == 1) {
			auto exact_ndv = activation.filter->ExactDistinctCount();
			if (exact_ndv.IsValid()) {
				domain_observation = equality_domains_.Observe(activation.sorted_src.front(), exact_ndv.GetIndex());
			}
		}
		bool domain_suppressed = equality_domains_.Suppresses(activation.sorted_src.front(),
		                                                      activation.sorted_dst.front(), domain_observation);
		if (ClientConfig::GetConfig(context).enable_profiler || config.log_transfer_steps) {
			if (domain_observation.kind != EqualityDomainTracker::ObservationKind::UNTRACKED) {
				std::cerr << "    [Bloom-Domain] src=[" << source_table_id << "] dest=[" << activation.edge->destination
				          << "] cols=" << activation.sorted_src.front().column_index << ">"
				          << activation.sorted_dst.front().column_index
				          << " observation=" << DomainObservationName(domain_observation.kind)
				          << " previous_ndv=" << domain_observation.previous_ndv
				          << " current_ndv=" << domain_observation.current_ndv
				          << " version=" << domain_observation.version << " suppress=" << (domain_suppressed ? 1 : 0)
				          << '\n';
			}
		}
		if (domain_suppressed) {
			// The destination already consumed this exact equality-domain version.
			continue;
		}
		activation.edge->filter_type = activation.filter->ToString();

		auto &dest_filters = cascade_filters_[activation.edge->destination];
		bool subsumed = false;
		for (auto it = dest_filters.begin(); it != dest_filters.end();) {
			// Result-expression containment proves filter
			// containment only for exact filters, not Bloom acceptance domains.
			if (it->bindings != activation.sorted_dst || (!it->filter->IsExact() || !activation.filter->IsExact())) {
				++it;
				continue;
			}
			const bool new_implies_old = state_.Lineage().ImpliesCached(activation.snapshot, it->lineage);
			const bool old_implies_new = state_.Lineage().ImpliesCached(it->lineage, activation.snapshot);
			if (old_implies_new && !new_implies_old) {
				subsumed = true;
				break;
			}
			if (new_implies_old && !old_implies_new) {
				it = dest_filters.erase(it);
			} else {
				++it;
			}
		}
		if (subsumed) {
			continue;
		}
		if (ClientConfig::GetConfig(context).enable_profiler || config.log_transfer_steps) {
			std::cerr << "  [Bloom-Transfer] src=[" << source_table_id << "] dest=[" << activation.edge->destination
			          << "] source_cols=";
			for (idx_t i = 0; i < activation.sorted_src.size(); i++) {
				if (i > 0) {
					std::cerr << ",";
				}
				std::cerr << activation.sorted_src[i].column_index;
			}
			std::cerr << " dest_cols=";
			for (idx_t i = 0; i < activation.sorted_dst.size(); i++) {
				if (i > 0) {
					std::cerr << ",";
				}
				std::cerr << activation.sorted_dst[i].column_index;
			}
			std::cerr << " filter=" << activation.edge->filter_type
			          << " cache=" << (activation.cache_hit ? "hit" : "miss") << '\n';
		}

		auto filter_identity = activation.snapshot.StableHash();
		CascadeFilter cf;
		cf.bindings = activation.sorted_dst;
		cf.filter = activation.filter;
		if (activation.filter->IsExact()) {
			cf.acceptance = activation.snapshot;
		} else {
			auto found = acceptance_lineage_.find(activation.filter.get());
			if (found == acceptance_lineage_.end()) {
				found = acceptance_lineage_
				            .emplace(activation.filter.get(), state_.Lineage().NewPredicate(activation.sorted_src))
				            .first;
			}
			cf.acceptance = found->second;
		}
		cf.lineage = std::move(activation.snapshot);
		dest_filters.push_back(std::move(cf));
		auto *dest_op = table_operator_manager.GetTableOperator(activation.edge->destination);
		if (dest_op) {
			executor_.AttachFilterToScanner(*dest_op, activation.sorted_dst, activation.filter, filter_identity);
		}
		equality_domains_.MarkApplied(activation.sorted_dst.front(), domain_observation);
		effective.push_back(activation.edge);
	}
	return effective;
}

} // namespace duckdb
