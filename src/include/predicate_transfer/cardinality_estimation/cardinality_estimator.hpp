#pragma once

#include "predicate_transfer/filter/filter.hpp"
#include "predicate_transfer/table_scanner/table_scanner.hpp"

namespace duckdb {

struct DirectFilterInfo {
	vector<ColumnBinding> bindings;
	shared_ptr<RPTFilter> filter;
};

class RPTCardinalityEstimator {
public:
	virtual ~RPTCardinalityEstimator() = default;
	virtual idx_t Estimate(const LogicalOperator &op) = 0;
	virtual idx_t Estimate(const LogicalOperator &op, const vector<DirectFilterInfo> &filters) = 0;
	virtual idx_t Estimate(TableScanner &scanner, const vector<DirectFilterInfo> &filters) = 0;
	//! Filter time extrapolated by the most recent Estimate call, in milliseconds.
	virtual double FilterTimeMS() const {
		return 0;
	}
	//! Release the base sample and return its profiled storage-column order, if available.
	virtual vector<column_t> ReleaseSample(const LogicalOperator &op) {
		return {};
	}
	//! Memory retained by query-local samples and their filtered views.
	virtual idx_t MemoryUsage() const = 0;
};

shared_ptr<ColumnDataCollection> ExecutePlanAndCollect(ClientContext &context, unique_ptr<LogicalOperator> plan);

} // namespace duckdb
