#pragma once

namespace duckdb {
class ClientContext;
class LogicalOperator;
void RestrictListMembershipInputs(ClientContext &context, LogicalOperator &plan);

void BoundOrderedProducts(ClientContext &context, LogicalOperator &plan);
void OptimizeGroupedOrder(ClientContext &context, LogicalOperator &plan);
} // namespace duckdb
