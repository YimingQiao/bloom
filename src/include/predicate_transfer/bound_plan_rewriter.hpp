#pragma once

#include "duckdb/common/unique_ptr.hpp"

namespace duckdb {
struct PlannerExtensionInput;
struct BoundStatement;
class LogicalOperator;
class ClientContext;

void FactorMembershipProducts(ClientContext &context, unique_ptr<LogicalOperator> &op);

void RewriteBloomBoundStatement(PlannerExtensionInput &input, BoundStatement &statement);
} // namespace duckdb
