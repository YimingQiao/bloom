#pragma once

#include "duckdb/main/client_context.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/column_binding.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"

namespace duckdb {
//! Reject subtrees whose tasks may look up DuckDB's active query Executor,
//! which is not registered while Bloom runs during optimization.
const char *OptimizerExecutionUnsafeReason(const LogicalOperator &op, ClientContext &context);

class LogicalMaterializedCTE;
class LogicalGet;

class TableOperatorManager {
public:
	explicit TableOperatorManager(ClientContext &context) : context(context) {
	}

	ClientContext &context;

public:
	const char *Build(LogicalOperator &plan);
	static bool IsPrimaryLookup(LogicalOperator &input, ColumnBinding key, bool allow_filtered = false);
	static bool IsPrimaryKeyColumn(LogicalGet &get, ColumnBinding binding);
	LogicalMaterializedCTE *GetCTE(TableIndex index) const;
	bool HasRuntimeCTEInputs() const {
		return !runtime_cte_inputs.empty();
	}
	const unordered_map<idx_t, reference<LogicalOperator>> &GetAllTableOperators() const {
		return table_operators;
	}
	const vector<reference<LogicalOperator>> &GetAllJoinOperators() const {
		return join_operators;
	}
	vector<reference<LogicalOperator>> GetTableInDFSOrder() const {
		return table_dfs_order;
	}

	LogicalOperator *GetTableOperator(idx_t table_idx);
	const LogicalOperator *GetTableOperator(idx_t table_idx) const;
	ColumnBinding GetRenaming(ColumnBinding col_binding);

	//! Clear stored operator references (call after plan modification to prevent dangling refs).
	void ClearTableOperators() {
		table_operators.clear();
		join_operators.clear();
		table_dfs_order.clear();
		contains_join_set_.clear();
		runtime_cte_inputs.clear();
		cte_definitions.clear();
	}

	bool IsRuntimeCTEInput(idx_t table_id) const {
		return runtime_cte_inputs.count(table_id) != 0;
	}

	//! A deferred materialized CTE uses the same table id before and after its producer runs.
	void SuspendCTEInput(idx_t id) {
		runtime_cte_inputs.insert(id);
	}
	void ResumeCTEInput(idx_t id) {
		runtime_cte_inputs.erase(id);
	}

	static idx_t GetScalarTableIndex(const LogicalOperator &op);

	static string GetTableName(const LogicalOperator &op);
	string GetColumnName(const ColumnBinding &binding);

private:
	void AddTableOperator(LogicalOperator &op);
	const char *excluded_input_reason = nullptr;

	//! Two-pass extraction:
	//!   Pass 1 (CollectJoins): walk the plan, collect inner equi-joins into
	//!     join_operators and build contains_join_set_ — the set of operators
	//!     whose subtree contains at least one inner equi-join.
	//!   Pass 2 (CollectTableOperators): admit any subtree NOT in
	//!     contains_join_set_ as a table operator. When descending through
	//!     contains_join_set_ operators, record PROJECTION/AGG renames so
	//!     upstream join conditions can resolve to the admitted subtree's
	//!     table_index.
	bool CollectJoins(LogicalOperator &op);
	void CollectTableOperators(LogicalOperator &op, bool has_join_above = false);
	void RecordRenameOneLevel(LogicalOperator &op);

	static bool HasTransferCondition(const LogicalOperator &op);


	struct HashFunc {
		size_t operator()(const ColumnBinding &key) const {
			return std::hash<uint64_t> {}(key.table_index.index) ^ (std::hash<uint64_t> {}(key.column_index) << 1U);
		}
	};
	unordered_map<ColumnBinding, ColumnBinding, HashFunc> rename_col_bindings;

	vector<reference<LogicalOperator>> join_operators;
	vector<reference<LogicalOperator>> table_dfs_order;
	unordered_map<idx_t, reference<LogicalOperator>> table_operators;

	//! Operators whose subtree contains at least one inner equi-join.
	//! Populated by CollectJoins (pass 1), consumed by CollectTableOperators
	//! (pass 2). Cleared on ClearTableOperators.
	unordered_set<const LogicalOperator *> contains_join_set_;
	unordered_set<idx_t> runtime_cte_inputs;
	unordered_map<TableIndex, LogicalMaterializedCTE *> cte_definitions;
};
} // namespace duckdb
