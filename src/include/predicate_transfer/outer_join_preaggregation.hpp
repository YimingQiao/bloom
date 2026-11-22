#pragma once

#include "duckdb/common/unique_ptr.hpp"

namespace duckdb {
class LogicalOperator;
struct PlannerExtensionInput;

// Preaggregate one many-side input per eligible group before join expansion.
void PreaggregateOuterJoins(PlannerExtensionInput &input, unique_ptr<LogicalOperator> &plan);
} // namespace duckdb
