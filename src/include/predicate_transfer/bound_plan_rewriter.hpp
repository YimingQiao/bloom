#pragma once

namespace duckdb {
struct PlannerExtensionInput;
struct BoundStatement;

void RewriteBloomBoundStatement(PlannerExtensionInput &input, BoundStatement &statement);
} // namespace duckdb
