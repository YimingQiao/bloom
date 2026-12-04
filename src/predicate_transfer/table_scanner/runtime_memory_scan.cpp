#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/column/column_data_scan_states.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/storage/table/column_segment.hpp"

namespace duckdb {
namespace {
struct RuntimeMemoryData : TableFunctionData {
	shared_ptr<ColumnDataCollection> rows;
	vector<idx_t> positions;

	RuntimeMemoryData(shared_ptr<ColumnDataCollection> rows, vector<idx_t> positions)
	    : rows(std::move(rows)), positions(std::move(positions)) {
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<RuntimeMemoryData>(rows, positions);
	}
	bool Equals(const FunctionData &other) const override {
		auto &data = other.Cast<RuntimeMemoryData>();
		return rows.get() == data.rows.get() && positions == data.positions;
	}
};

struct RuntimeMemoryGlobal : GlobalTableFunctionState {
	ColumnDataParallelScanState scan;
	idx_t threads;
	idx_t MaxThreads() const override {
		return threads;
	}
};
struct RuntimeMemoryLocal : LocalTableFunctionState {
	ColumnDataLocalScanState scan;
	vector<pair<idx_t, unique_ptr<TableFilterState>>> filters;
};

unique_ptr<GlobalTableFunctionState> InitMemory(ClientContext &, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<RuntimeMemoryData>();
	auto state = make_uniq<RuntimeMemoryGlobal>();
	vector<column_t> columns;
	for (auto id : input.column_ids) {
		columns.push_back(data.positions.at(id));
	}
	data.rows->InitializeScan(state->scan, std::move(columns));
	state->threads = MaxValue<idx_t>(1, data.rows->ChunkCount());
	return std::move(state);
}

unique_ptr<LocalTableFunctionState> InitMemoryLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                    GlobalTableFunctionState *) {
	auto local = make_uniq<RuntimeMemoryLocal>();
	if (input.filters) {
		for (auto &filter : *input.filters) {
			local->filters.emplace_back(filter.GetIndex().GetIndex(),
			                            TableFilterState::Initialize(context.client, filter.Filter()));
		}
	}
	return std::move(local);
}

void ScanMemory(ClientContext &, TableFunctionInput &input, DataChunk &out) {
	auto &data = input.bind_data->Cast<RuntimeMemoryData>();
	auto &global = input.global_state->Cast<RuntimeMemoryGlobal>();
	auto &local = input.local_state->Cast<RuntimeMemoryLocal>();
	while (true) {
		idx_t chunk, segment, row;
		out.Reset();
		{
			lock_guard<mutex> lock(global.scan.lock);
			if (!data.rows->NextScanIndex(global.scan.scan_state, chunk, segment, row)) {
				return;
			}
		}
		data.rows->ScanAtIndex(global.scan, local.scan, out, chunk, segment, row);
		if (local.filters.empty()) {
			return;
		}
		auto size = out.size();
		auto count = size;
		// An unset selection means all rows. Filters may rebind it to a buffer sized for this chunk.
		SelectionVector selection;
		for (auto &entry : local.filters) {
			ColumnSegment::FilterSelection(selection, out.data[entry.first], *entry.second, size, count);
			if (!count) {
				break;
			}
		}
		if (count) {
			if (count != size) {
				out.Slice(selection, count);
			}
			return;
		}
		out.Reset();
	}
}
} // namespace

unique_ptr<LogicalOperator> MakeRuntimeMemoryGet(TableIndex index, const vector<LogicalType> &types,
                                                 vector<idx_t> positions, shared_ptr<ColumnDataCollection> rows,
                                                 shared_ptr<DynamicTableFilterSet> filters) {
	TableFunction scan("bloom_memory_scan", {}, ScanMemory, nullptr, InitMemory, InitMemoryLocal);
	scan.cardinality = [](ClientContext &, const FunctionData *bind) {
		auto count = bind->Cast<RuntimeMemoryData>().rows->Count();
		return make_uniq<NodeStatistics>(count, count);
	};
	scan.projection_pushdown = true;
	scan.filter_pushdown = true;
	vector<Identifier> names;
	for (idx_t i = 0; i < types.size(); ++i) {
		names.emplace_back("col" + to_string(i));
	}
	const auto row_count = rows->Count();
	auto bind = make_uniq<RuntimeMemoryData>(std::move(rows), std::move(positions));
	auto get = make_uniq<LogicalGet>(index, BoundTableFunction(scan), std::move(bind), types, std::move(names));
	for (idx_t i = 0; i < types.size(); ++i) {
		get->AddColumnId(i);
	}
	get->dynamic_filters = std::move(filters);
	get->SetEstimatedCardinality(row_count);
	get->ResolveOperatorTypes();
	return std::move(get);
}
} // namespace duckdb
