#pragma once

#include "predicate_transfer/cardinality_estimation/instant_sampler/instant_sampler.hpp"

namespace duckdb {

class RowGroupCollection;
class RowGroupSegmentTree;
struct TransactionData;

namespace instant_sampler_internal {

struct SelectedStorageVector {
	idx_t row_start;
	idx_t row_count;
	// An empty selection represents the entire contiguous range.
	vector<idx_t> sample_offsets;

	idx_t SampleCount() const {
		return sample_offsets.empty() ? row_count : sample_offsets.size();
	}
};

struct DirectStorageScanTiming {
	double locate_ms = 0;
	double decode_ms = 0;
	double filter_ms = 0;
	double append_ms = 0;
	double task_wall_ms = 0;
};

bool SupportsBasePhysicalScan(const LogicalType &type);
idx_t CeilDivide(idx_t value, idx_t divisor);
vector<idx_t> SelectStratifiedExactlyK(idx_t population_size, idx_t target_size, std::mt19937_64 &random);
vector<idx_t> AllocateProportionalQuotas(const vector<idx_t> &capacities, idx_t target_size);

void ExecuteStorageScan(ClientContext &context, RowGroupCollection &collection, RowGroupSegmentTree &row_group_tree,
                        const TransactionData &transaction, const vector<StorageIndex> &column_ids,
                        const vector<LogicalType> &column_types, const vector<SelectedStorageVector> &sample_vectors,
                        idx_t task_limit, bool collect_timing, bool snapshot_safe, const Expression *local_predicate,
                        InstantSampleResult &result);

} // namespace instant_sampler_internal
} // namespace duckdb
