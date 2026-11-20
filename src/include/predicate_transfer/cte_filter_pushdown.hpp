#pragma once

#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/common/unordered_map.hpp"

namespace duckdb {
class LogicalColumnDataGet;
struct ScanTransferFilter;
class TableOperatorManager;

void PushTransferScanPredicates(LogicalOperator &root, TableOperatorManager &tables);

using CTEPredicates = unordered_map<TableIndex, vector<unique_ptr<Expression>>>;

// Unary consumer predicates already expressed on this CTE's output columns.
void CollectCTEPredicates(LogicalOperator &consumer, TableIndex cte, CTEPredicates &predicates);

// Called for each installed conjunct, with bindings before scan-local remapping.
using CTEPredicateInstalled = std::function<void(LogicalOperator &, const Expression &, bool on_scan)>;

// For each producer input, push OR over references of AND over transferable
// predicates. An unfiltered reference makes that input's demand unrestricted.
idx_t PushCTEPredicates(unique_ptr<LogicalOperator> &definition, const CTEPredicates &predicates, bool log,
                        const CTEPredicateInstalled &on_install = {});
idx_t PushCTEPredicates(unique_ptr<LogicalOperator> &definition, const vector<LogicalColumnDataGet *> &references,
                        const vector<ScanTransferFilter> &incoming, CTEPredicates &predicates, bool log);
} // namespace duckdb
