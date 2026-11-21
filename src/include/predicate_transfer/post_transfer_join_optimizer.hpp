#pragma once

#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/optimizer.hpp"

namespace duckdb {

void OptimizePostTransferJoins(Optimizer &optimizer, LogicalOperator &plan,
                               reference_set_t<LogicalOperator> &updated, bool log_steps);

} // namespace duckdb
