#pragma once

namespace duckdb {
class BoundAggregateExpression;
class BoundColumnRefExpression;
class LogicalOperator;

const BoundColumnRefExpression *GetDistinctCountColumn(const BoundAggregateExpression &count);
void PropagateDistinctCountBounds(LogicalOperator &plan);
} // namespace duckdb
