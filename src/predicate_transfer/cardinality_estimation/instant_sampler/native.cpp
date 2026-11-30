#include "predicate_transfer/cardinality_estimation/instant_sampler/common.hpp"

#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"
#include "duckdb/transaction/transaction_data.hpp"

#include <algorithm>
#include <chrono>

namespace duckdb {
namespace {

using instant_sampler_internal::CeilDivide;
using instant_sampler_internal::ExecuteStorageScan;
using instant_sampler_internal::SelectedStorageVector;
using instant_sampler_internal::SelectStratifiedExactlyK;
using instant_sampler_internal::SupportsBasePhysicalScan;

static constexpr idx_t NATIVE_SAMPLE_TASK_LIMIT = 8;

struct PhysicalRowGroupSpan {
	idx_t row_start;
	idx_t row_count;
	idx_t access_count;
};

struct NativeSampleSource {
	NativeSampleSource(shared_ptr<RowGroupCollection> collection_p, shared_ptr<RowGroupSegmentTree> row_groups_p,
	                   DuckTransaction &transaction_p)
	    : collection(std::move(collection_p)), row_groups(std::move(row_groups_p)), transaction(transaction_p) {
	}

	shared_ptr<RowGroupCollection> collection;
	shared_ptr<RowGroupSegmentTree> row_groups;
	TransactionData transaction;
	vector<PhysicalRowGroupSpan> spans;
};

static unique_ptr<NativeSampleSource> PrepareNativeSampleSource(ClientContext &context, DataTable &table,
                                                                const vector<StorageIndex> &column_ids,
                                                                const vector<LogicalType> &column_types,
                                                                idx_t access_width, bool snapshot_safe,
                                                                InstantSampleResult &result) {
	D_ASSERT(access_width > 0);
	auto collection = table.GetRowGroupCollection();
	D_ASSERT(collection);
	D_ASSERT(!column_ids.empty());
	D_ASSERT(column_ids.size() == column_types.size());
	if (!collection || column_ids.empty() || column_ids.size() != column_types.size()) {
		throw InternalException("Native instant sample received an invalid column layout");
	}
	if (!snapshot_safe && std::any_of(column_types.begin(), column_types.end(),
	                                  [](const LogicalType &type) { return !SupportsBasePhysicalScan(type); })) {
		result.unavailable_reason = "native direct sampling does not support this column layout";
		return nullptr;
	}

	auto &transaction = DuckTransaction::Get(context, table.GetAttached());
	if (snapshot_safe && LocalStorage::Get(transaction).Find(table)) {
		result.status = InstantSampleStatus::UNSUPPORTED_SNAPSHOT;
		result.unavailable_reason = "transaction-local table rows are not sampled";
		return nullptr;
	}

	auto row_groups = collection->GetRowGroups();
	auto source = make_uniq<NativeSampleSource>(collection, row_groups, transaction);
	for (auto &node : row_groups->SegmentNodes()) {
		auto row_count = node.GetCount();
		if (row_count == 0) {
			continue;
		}
		auto access_count = CeilDivide(row_count, access_width);
		source->spans.push_back({node.GetRowStart(), row_count, access_count});
		result.candidate_rows += row_count;
		result.candidate_chunks += access_count;
	}
	result.total_row_groups = source->spans.size();
	result.sample = make_shared_ptr<ColumnDataCollection>(BufferAllocator::Get(context), column_types);
	result.status = InstantSampleStatus::SUCCESS;
	return source;
}

static void AppendNativeAccess(vector<SelectedStorageVector> &vectors, const PhysicalRowGroupSpan &span,
                                  idx_t local_start, idx_t count, bool snapshot_safe) {
	for (idx_t scanned = 0; scanned < count;) {
		const auto local_row = local_start + scanned;
		const auto row_start = span.row_start + local_row;
		const auto vector_offset = local_row % STANDARD_VECTOR_SIZE;
		const auto scan_count = MinValue<idx_t>(count - scanned, STANDARD_VECTOR_SIZE - vector_offset);
		if (snapshot_safe) {
			// MVCC visibility is evaluated on aligned vectors. Merge accesses
			// that touch the same vector before asking DuckDB to scan it.
			const auto vector_start = row_start - vector_offset;
			const auto vector_count =
			    MinValue<idx_t>(STANDARD_VECTOR_SIZE, span.row_start + span.row_count - vector_start);
			if (vectors.empty() || vectors.back().row_start != vector_start) {
				vectors.push_back({vector_start, vector_count, {}});
			}
			auto &offsets = vectors.back().sample_offsets;
			for (idx_t i = 0; i < scan_count; i++) {
				offsets.push_back(vector_offset + i);
			}
		} else {
			vectors.push_back({row_start, scan_count, {}});
		}
		scanned += scan_count;
	}
}

} // namespace

InstantSampleResult BuildInstantNativeSample(ClientContext &context, DataTable &table,
                                                const vector<StorageIndex> &column_ids,
                                                const vector<LogicalType> &column_types, idx_t target_access_points,
                                                idx_t rows_per_access, bool collect_timing, bool snapshot_safe,
                                                const Expression *local_predicate, std::mt19937_64 &random) {
	InstantSampleResult result;
	result.source = InstantSampleSource::NATIVE;
	auto metadata_started = std::chrono::steady_clock::now();
	D_ASSERT(target_access_points > 0);
	D_ASSERT(rows_per_access > 0);
	auto source =
	    PrepareNativeSampleSource(context, table, column_ids, column_types, rows_per_access, snapshot_safe, result);
	if (!source) {
		return result;
	}
	auto ordinals = SelectStratifiedExactlyK(result.candidate_chunks, target_access_points, random);
	vector<SelectedStorageVector> sample_vectors;
	sample_vectors.reserve(ordinals.size());
	// Access ordinals are ordered, so walk the row groups once.
	result.selected_row_offsets.reserve(ordinals.size());
	idx_t group = 0;
	idx_t first_access = 0;
	idx_t previous_group = 0;
	for (auto ordinal : ordinals) {
		while (ordinal >= first_access + source->spans[group].access_count) {
			first_access += source->spans[group++].access_count;
		}
		const auto &span = source->spans[group];
		const auto local_start = (ordinal - first_access) * rows_per_access;
		const auto count = MinValue<idx_t>(rows_per_access, span.row_count - local_start);
		if (result.selected_row_groups == 0 || previous_group != group) {
			previous_group = group;
			result.selected_row_groups++;
		}
		result.selected_row_offsets.push_back(span.row_start + local_start);
		AppendNativeAccess(sample_vectors, span, local_start, count, snapshot_safe);
	}
	result.metadata_ms =
	    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - metadata_started).count();
	if (sample_vectors.empty()) {
		return result;
	}

	auto scan_started = std::chrono::steady_clock::now();
	ExecuteStorageScan(context, *source->collection, *source->row_groups, source->transaction, column_ids, column_types,
	                   sample_vectors, NATIVE_SAMPLE_TASK_LIMIT, collect_timing, snapshot_safe, local_predicate,
	                   result);
	result.scan_ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - scan_started).count();
	return result;
}

} // namespace duckdb
