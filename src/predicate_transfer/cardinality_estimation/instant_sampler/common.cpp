#include "predicate_transfer/cardinality_estimation/instant_sampler/common.hpp"

#include "duckdb/common/fsst.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/compression/dict_fsst/decompression.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/standard_column_data.hpp"
#include "duckdb/transaction/transaction_data.hpp"

#include <algorithm>
#include <chrono>
#include <random>

namespace duckdb {
namespace instant_sampler_internal {

// Owns the strings decoded from one segment for the lifetime of the scan state.
class SampleDictFSSTScanState : public dict_fsst::CompressedStringScanState {
public:
	explicit SampleDictFSSTScanState(ColumnSegment &segment)
	    : CompressedStringScanState(segment, BufferManager::GetBufferManager(segment.GetDatabase()).Pin(
	                                             segment.GetBlockHandle())),
	      decoded_strings(segment.GetType(), nullptr) {
		Initialize(false);
		if (mode == dict_fsst::DictFSSTMode::FSST_ONLY) {
			return;
		}
		offsets.resize(dict_count);
		idx_t offset = 0;
		for (idx_t index = 0; index < dict_count; index++) {
			offsets[index] = NumericCast<uint32_t>(offset);
			offset += string_lengths[index];
		}
		if (offset > dictionary_size) {
			throw IOException("DICT_FSST sample dictionary lengths exceed the segment dictionary size");
		}
		if (decoder) {
			decoded.resize(dict_count);
		}
	}

	void ScanSample(Vector &result, idx_t result_offset, idx_t start, idx_t count) {
		if (mode == dict_fsst::DictFSSTMode::FSST_ONLY) {
			ScanToFlatVector(result, result_offset, start, count);
			return;
		}

		auto &indices = GetSelVec(start, count);
		auto output = FlatVector::Writer<string_t>(result, count, result_offset);
		for (idx_t row = 0; row < count; row++) {
			const auto index = indices.get_index(row);
			if (index >= dict_count) {
				throw IOException("DICT_FSST sample references an invalid dictionary index");
			}
			if (index == 0) {
				output.WriteNull();
				continue;
			}
			output.WriteStringRef(ReadString(index));
		}
	}

private:
	string_t ReadString(idx_t index) {
		const auto length = string_lengths[index];
		auto data = char_ptr_cast(dict_ptr + offsets[index]);
		if (!decoder || length == 0) {
			return string_t(data, length);
		}
		auto &value = decoded[index];
		if (value.GetSize() == 0) {
			value = FSSTPrimitives::DecompressValue(decoder, StringVector::GetStringAllocator(decoded_strings), data,
			                                        length);
		}
		return value;
	}

	Vector decoded_strings;
	vector<uint32_t> offsets;
	vector<string_t> decoded;
};

static void ScanBaseLeafRange(ColumnData &column, ColumnScanState &scan_state, idx_t offset, idx_t count,
                              Vector &result) {
	scan_state.previous_states.clear();
	auto &segments = column.GetSegmentTree();
	idx_t scanned = 0;
	while (scanned < count) {
		const auto position = offset + scanned;
		auto segment = scan_state.current;
		// Each task visits its ranges in storage order. Keep the codec state
		// (and its decompressed dictionary) while advancing within a segment.
		if (!scan_state.initialized || scan_state.segment_tree != &segments || position < scan_state.internal_index ||
		    position >= segment->GetRowStart() + segment->GetCount()) {
			if (scanned > 0) {
				// Strings already written to this vector may reference the old state.
				scan_state.previous_states.push_back(std::move(scan_state.scan_state));
			}
			column.ColumnData::InitializeScanWithOffset(scan_state, position);
			segment = scan_state.current;
			auto &node = segment->GetNode();
			if (node.GetCompressionFunction().type == CompressionType::COMPRESSION_DICT_FSST) {
				scan_state.scan_state = make_uniq<SampleDictFSSTScanState>(node);
			} else {
				node.InitializeScan(scan_state);
			}
			scan_state.initialized = true;
		}
		scan_state.offset_in_column = position;
		if (scan_state.internal_index < position) {
			segment->GetNode().Skip(scan_state);
		}
		auto scan_count = MinValue<idx_t>(count - scanned, segment->GetRowStart() + segment->GetCount() - position);
		auto &node = segment->GetNode();
		if (node.GetCompressionFunction().type == CompressionType::COMPRESSION_DICT_FSST) {
			scan_state.scan_state->Cast<SampleDictFSSTScanState>().ScanSample(result, scanned,
			                                                               scan_state.GetPositionInSegment(),
			                                                               scan_count);
		} else {
			node.Scan(scan_state, scan_count, result, scanned, ScanVectorType::SCAN_FLAT_VECTOR);
		}
		scan_state.offset_in_column = position + scan_count;
		scan_state.internal_index = scan_state.offset_in_column;
		scanned += scan_count;
	}
}

static void ScanBasePhysicalRange(ColumnData &column, ColumnScanState &scan_state, idx_t offset, idx_t count,
                                  Vector &result) {
	// The direct mode is intentionally independent of DuckDB's update/delete
	// overlays. Scan immutable base segments and their base validity segments
	// without inspecting ColumnData::updates; this also avoids a precheck/read
	// race with a concurrent update. Direct sampling rejects nested/geometry
	// columns before reaching this helper, so every column here is standard.
	auto &standard_column = column.Cast<StandardColumnData>();
	if (scan_state.child_states.size() != 1) {
		throw InternalException("Base instant sample expected one validity scan state");
	}
	auto &validity = standard_column.GetValidityData();
	auto &validity_state = scan_state.child_states[0];
	// Value and validity segments have independent boundaries and cursors.
	ScanBaseLeafRange(column, scan_state, offset, count, result);
	ScanBaseLeafRange(validity, validity_state, offset, count, result);
}

bool SupportsBasePhysicalScan(const LogicalType &type) {
	// Nested types have child storage layouts, while GEOMETRY uses GeoColumnData
	// despite having a scalar physical type. Snapshot mode can still sample them
	// through DuckDB's normal row-group scan.
	return !type.IsNested() && type.id() != LogicalTypeId::GEOMETRY;
}

idx_t CeilDivide(idx_t value, idx_t divisor) {
	D_ASSERT(divisor > 0);
	return value / divisor + (value % divisor != 0);
}

static idx_t ReadSampleVector(ClientContext &context, RowGroupCollection &collection,
                              RowGroupSegmentTree &row_group_tree, TransactionData transaction,
                              const vector<StorageIndex> &column_ids, TableScanState &scan_state, DataChunk &scan_chunk,
                              DataChunk &result_chunk, const SelectedStorageVector &range, bool snapshot_safe,
                              DirectStorageScanTiming *timing) {
	auto locate_started = timing ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point {};
	auto row_group = row_group_tree.GetSegment(range.row_start);
	if (!row_group) {
		throw InternalException("Instant sample row is outside the table row groups");
	}
	auto local_offset = range.row_start - row_group->GetRowStart();
	if (range.row_count > row_group->GetCount() - local_offset) {
		throw InternalException("Instant sample range crosses a DuckDB row group");
	}
	auto &row_group_data = row_group->GetNode();
	if (timing) {
		timing->locate_ms +=
		    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - locate_started).count();
	}

	auto decode_started = timing ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point {};
	scan_chunk.Reset();
	const auto result_offset = result_chunk.size();
	idx_t selected_count = 0;
	if (snapshot_safe) {
		D_ASSERT(local_offset % STANDARD_VECTOR_SIZE == 0);
		const auto &offsets = range.sample_offsets;
		const auto desired_count = offsets.size();
		SelectionVector selected(desired_count);
		auto vector_index = local_offset / STANDARD_VECTOR_SIZE;
		auto scan_end = range.row_start + range.row_count;
		if (!RowGroupCollection::InitializeScanInRowGroup(context, scan_state.table_state, collection, *row_group,
		                                                  vector_index, scan_end)) {
			throw InternalException("Instant sample could not initialize its row-group scan");
		}

		row_group_data.Scan(ScanOptions(transaction), scan_state.table_state, scan_chunk);
		auto visible_count = scan_chunk.size();
		if (visible_count == range.row_count) {
			for (auto offset : offsets) {
				selected.set_index(selected_count++, offset);
			}
		} else {
			idx_t visible_index = 0;
			idx_t desired_index = 0;
			while (visible_index < visible_count && desired_index < desired_count) {
				auto source_index = scan_state.table_state.valid_sel.get_index(visible_index);
				auto desired_offset = offsets[desired_index];
				if (source_index < desired_offset) {
					visible_index++;
				} else if (source_index > desired_offset) {
					desired_index++;
				} else {
					selected.set_index(selected_count++, visible_index);
					visible_index++;
					desired_index++;
				}
			}
		}
		if (selected_count > 0) {
			scan_chunk.Slice(selected, selected_count);
			scan_chunk.Flatten();
		}
	} else {
		D_ASSERT(range.sample_offsets.empty());
		// Sampling only guides the optimizer, so the performance-first path reads
		// the narrow base-segment range. It deliberately ignores update overlays,
		// delete visibility, and transaction-local rows; the actual query is still
		// executed through DuckDB's normal MVCC-aware table scan.
		for (idx_t col = 0; col < column_ids.size(); col++) {
			auto &column = row_group_data.GetRawColumnData(column_ids[col]);
			ScanBasePhysicalRange(column, scan_state.table_state.column_scans[col], local_offset, range.row_count,
			                      scan_chunk.data[col]);
		}
		scan_chunk.SetChildCardinality(range.row_count);
		selected_count = range.row_count;
	}
	if (selected_count > 0) {
		for (idx_t col = 0; col < result_chunk.ColumnCount(); col++) {
			VectorOperations::Copy(scan_chunk.data[col], result_chunk.data[col], selected_count, 0, result_offset);
		}
	}
	result_chunk.SetChildCardinality(result_offset + selected_count);
	if (timing) {
		timing->decode_ms +=
		    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - decode_started).count();
	}
	return selected_count;
}

struct StorageSampleJob {
	ClientContext &context;
	RowGroupCollection &collection;
	RowGroupSegmentTree &row_group_tree;
	TransactionData transaction;
	const vector<StorageIndex> &column_ids;
	const vector<LogicalType> &column_types;
	const vector<SelectedStorageVector> &sample_vectors;
	vector<shared_ptr<ColumnDataCollection>> &outputs;
	vector<idx_t> &sampled_rows;
	vector<DirectStorageScanTiming> *timings;
	idx_t task_count;
	bool snapshot_safe;
};

static void ExecuteStorageSampleTask(idx_t task_id, StorageSampleJob &job, unique_ptr<Expression> local_predicate) {
	auto task_started = job.timings ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point {};
	auto timing = job.timings ? &(*job.timings)[task_id] : nullptr;
	auto &allocator = BufferAllocator::Get(job.context);
	auto local = make_shared_ptr<ColumnDataCollection>(allocator, job.column_types);
	ColumnDataAppendState append_state;
	local->InitializeAppend(append_state);
	TableScanState scan_state;
	scan_state.Initialize(job.column_ids, job.context);
	if (!job.snapshot_safe) {
		// Direct scans initialize each selected column at the exact sampled
		// offset. Build the stable child-state shape once per task instead of
		// running RowGroup::InitializeScanWithOffset for every micro-range and
		// immediately overwriting all of those states.
		scan_state.table_state.Initialize(job.context, job.collection.GetTypes());
	}
	DataChunk scan_chunk;
	scan_chunk.Initialize(allocator, job.column_types);
	DataChunk chunk;
	chunk.Initialize(allocator, job.column_types);
	unique_ptr<ExpressionExecutor> filter_executor;
	if (local_predicate) {
		filter_executor = make_uniq<ExpressionExecutor>(job.context);
		filter_executor->AddExpression(*local_predicate);
	}
	// Vectors are physically sorted. Give each task one contiguous slice so
	// its vector scans retain physical locality.
	auto vector_begin = task_id * job.sample_vectors.size() / job.task_count;
	auto vector_end = (task_id + 1) * job.sample_vectors.size() / job.task_count;
	idx_t task_sampled_rows = 0;
	SelectionVector selection(STANDARD_VECTOR_SIZE);
	auto flush = [&]() {
		if (chunk.size() == 0) {
			return;
		}
		if (filter_executor) {
			auto filter_started = timing ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point {};
			auto survivor_count = filter_executor->SelectExpression(chunk, selection);
			if (timing) {
				timing->filter_ms +=
				    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - filter_started)
				        .count();
			}
			if (survivor_count == 0) {
				chunk.Reset();
				return;
			}
			if (survivor_count < chunk.size()) {
				chunk.Slice(selection, survivor_count);
				chunk.Flatten();
			}
		}
		auto append_started = timing ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point {};
		local->Append(append_state, chunk);
		if (timing) {
			timing->append_ms +=
			    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - append_started).count();
		}
		chunk.Reset();
	};
	for (idx_t index = vector_begin; index < vector_end; index++) {
		auto &sample_vector = job.sample_vectors[index];
		auto candidate_count = sample_vector.SampleCount();
		D_ASSERT(candidate_count <= STANDARD_VECTOR_SIZE);
		if (candidate_count > STANDARD_VECTOR_SIZE - chunk.size()) {
			flush();
		}
		task_sampled_rows += ReadSampleVector(job.context, job.collection, job.row_group_tree, job.transaction,
		                                      job.column_ids, scan_state, scan_chunk, chunk, sample_vector,
		                                      job.snapshot_safe, timing);
		if (chunk.size() == STANDARD_VECTOR_SIZE) {
			flush();
		}
	}
	flush();
	job.sampled_rows[task_id] = task_sampled_rows;
	if (timing) {
		timing->task_wall_ms =
		    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - task_started).count();
	}
	job.outputs[task_id] = std::move(local);
}

class StorageSampleTask : public BaseExecutorTask {
public:
	StorageSampleTask(TaskExecutor &executor, idx_t task_id, StorageSampleJob &job,
	                  unique_ptr<Expression> local_predicate)
	    : BaseExecutorTask(executor), task_id(task_id), job(job), local_predicate(std::move(local_predicate)) {
	}

	void ExecuteTask() override {
		ExecuteStorageSampleTask(task_id, job, std::move(local_predicate));
	}

	string TaskType() const override {
		return "RPTStorageSample";
	}

private:
	idx_t task_id;
	StorageSampleJob &job;
	unique_ptr<Expression> local_predicate;
};

vector<idx_t> SelectStratifiedExactlyK(idx_t population_size, idx_t target_size, std::mt19937_64 &random) {
	vector<idx_t> result;
	if (population_size == 0 || target_size == 0) {
		return result;
	}
	target_size = MinValue<idx_t>(population_size, target_size);
	result.reserve(target_size);
	for (idx_t i = 0; i < target_size; i++) {
		auto begin = i * population_size / target_size;
		auto end = (i + 1) * population_size / target_size;
		std::uniform_int_distribution<idx_t> distribution(begin, end - 1);
		result.push_back(distribution(random));
	}
	return result;
}

vector<idx_t> AllocateProportionalQuotas(const vector<idx_t> &capacities, idx_t target_size) {
	vector<idx_t> quotas(capacities.size(), 0);
	idx_t population_size = 0;
	for (auto capacity : capacities) {
		population_size += capacity;
	}
	if (population_size == 0 || target_size == 0) {
		return quotas;
	}
	target_size = MinValue(target_size, population_size);
	vector<pair<long double, idx_t>> fractional;
	fractional.reserve(capacities.size());
	idx_t allocated = 0;
	for (idx_t i = 0; i < capacities.size(); i++) {
		auto exact = static_cast<long double>(target_size) * static_cast<long double>(capacities[i]) /
		             static_cast<long double>(population_size);
		quotas[i] = MinValue<idx_t>(capacities[i], static_cast<idx_t>(exact));
		allocated += quotas[i];
		fractional.emplace_back(exact - static_cast<long double>(quotas[i]), i);
	}
	std::sort(fractional.begin(), fractional.end(), [](const auto &left, const auto &right) {
		return left.first == right.first ? left.second < right.second : left.first > right.first;
	});
	for (auto &remainder : fractional) {
		if (allocated == target_size) {
			break;
		}
		auto index = remainder.second;
		if (quotas[index] < capacities[index]) {
			quotas[index]++;
			allocated++;
		}
	}
	D_ASSERT(allocated == target_size);
	return quotas;
}

void ExecuteStorageScan(ClientContext &context, RowGroupCollection &collection, RowGroupSegmentTree &row_group_tree,
                        const TransactionData &transaction, const vector<StorageIndex> &column_ids,
                        const vector<LogicalType> &column_types, const vector<SelectedStorageVector> &sample_vectors,
                        idx_t task_limit, bool collect_timing, bool snapshot_safe, const Expression *local_predicate,
                        InstantSampleResult &result) {
	if (sample_vectors.empty()) {
		return;
	}
	D_ASSERT(task_limit > 0);
	for (auto &sample_vector : sample_vectors) {
		result.decoded_rows += sample_vector.row_count;
	}
	D_ASSERT(result.decoded_rows > 0);
	// Keep at least half a vector of decoding per task and avoid splitting
	// the scan when the async executor has no workers.
	const auto available_workers = MaxValue<idx_t>(TaskScheduler::GetScheduler(context).NumberOfAsyncThreads(), 1);
	const auto useful_tasks = CeilDivide(result.decoded_rows, STANDARD_VECTOR_SIZE / 2);
	const auto task_count = std::min({task_limit, sample_vectors.size(), useful_tasks, available_workers});
	D_ASSERT(task_count > 0);
	result.task_count = task_count;
	vector<shared_ptr<ColumnDataCollection>> task_outputs(task_count);
	vector<idx_t> task_sampled_rows(task_count, 0);
	vector<unique_ptr<Expression>> local_predicates(task_count);
	if (local_predicate) {
		for (auto &task_predicate : local_predicates) {
			task_predicate = local_predicate->Copy();
		}
	}
	vector<DirectStorageScanTiming> task_timings;
	if (collect_timing) {
		task_timings.resize(task_count);
	}
	StorageSampleJob job {
	    context,      collection,     row_group_tree, transaction,       column_ids,
	    column_types, sample_vectors, task_outputs,   task_sampled_rows, collect_timing ? &task_timings : nullptr,
	    task_count,   snapshot_safe};
	if (task_count == 1) {
		auto wait_started = std::chrono::steady_clock::now();
		ExecuteStorageSampleTask(0, job, std::move(local_predicates[0]));
		if (collect_timing) {
			result.wait_ms =
			    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - wait_started).count();
		}
	} else {
		// Every object borrowed by a task remains alive until WorkOnTasks returns.
		auto scheduler_setup_started = std::chrono::steady_clock::now();
		TaskExecutor executor(context, TaskSchedulerType::ASYNC);
		if (collect_timing) {
			result.scheduler_setup_ms =
			    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - scheduler_setup_started)
			        .count();
		}
		auto schedule_started = std::chrono::steady_clock::now();
		for (idx_t task = 0; task < task_count; task++) {
			executor.ScheduleTask(make_uniq<StorageSampleTask>(executor, task, job, std::move(local_predicates[task])));
		}
		if (collect_timing) {
			result.schedule_ms =
			    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - schedule_started).count();
		}
		auto wait_started = std::chrono::steady_clock::now();
		executor.WorkOnTasks();
		if (collect_timing) {
			result.wait_ms =
			    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - wait_started).count();
		}
	}
	if (collect_timing) {
		for (auto &timing : task_timings) {
			result.locate_ms += timing.locate_ms;
			result.decode_ms += timing.decode_ms;
			result.filter_ms += timing.filter_ms;
			result.append_ms += timing.append_ms;
			result.task_wall_ms += timing.task_wall_ms;
		}
	}
	for (auto sampled_rows : task_sampled_rows) {
		result.sampled_rows += sampled_rows;
	}
	auto combine_started = std::chrono::steady_clock::now();
	for (auto &task_output : task_outputs) {
		if (task_output) {
			result.sample->Combine(*task_output);
		}
	}
	if (collect_timing) {
		result.combine_ms =
		    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - combine_started).count();
	}
}

} // namespace instant_sampler_internal
} // namespace duckdb
