#pragma once

#include <utility>

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "predicate_transfer/config.hpp"
#include "predicate_transfer/cte_filter_pushdown.hpp"

namespace duckdb {

class LogicalColumnDataGet;
struct ScanTransferFilter;

//! Each deferred definition has a single shared result and one outer graph node
//! per reference. Materialize it once after its references receive outer demand.
class MaterializedCTELifter {
public:
	MaterializedCTELifter(Optimizer &optimizer, ClientContext &context, RPTOptimizerConfig config)
	    : optimizer(optimizer), context(context), config(std::move(config)) {
	}

	//! Top-down recursive walker. Returns the rewritten plan.
	unique_ptr<LogicalOperator> Lift(unique_ptr<LogicalOperator> op, bool scope_root = true);

	struct PendingCTE {
		TableIndex id;
		unique_ptr<LogicalOperator> definition;
		vector<LogicalColumnDataGet *> scans;
		CTEPredicates predicates;
	};
	vector<PendingCTE> &Pending() {
		return pending;
	}
	void Materialize(PendingCTE &group, const vector<ScanTransferFilter> &filters);
	void MaterializeRemaining();

private:
	//! Execute a logical plan that has passed the logical safety preflight and
	//! return the resulting ColumnDataCollection.
	unique_ptr<ColumnDataCollection> ExecutePlan(unique_ptr<LogicalOperator> plan);

	unique_ptr<ColumnDataCollection> MaterializeDefinition(unique_ptr<LogicalOperator> definition);
	vector<PendingCTE> pending;
	Optimizer &optimizer;
	ClientContext &context;
	RPTOptimizerConfig config;
};

} // namespace duckdb
