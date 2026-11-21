#pragma once

namespace duckdb {
class LogicalOperator;
void PropagateDistinctCountBounds(LogicalOperator &plan);
} // namespace duckdb
