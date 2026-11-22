#pragma once

#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/optimizer.hpp"

namespace duckdb {

void OptimizePostTransferJoins(Optimizer &optimizer, LogicalOperator &plan,
                               const reference_set_t<LogicalOperator> &transfer_inputs, bool log_steps);

} // namespace duckdb
