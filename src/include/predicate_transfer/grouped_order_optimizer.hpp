#pragma once

namespace duckdb {
class ClientContext;
class LogicalOperator;

void BoundOrderedProducts(ClientContext &context, LogicalOperator &plan);
} // namespace duckdb
