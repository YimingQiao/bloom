#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {
class LogicalAggregate;
}

namespace duckdb::predicate_transfer_graph {

bool IsGroupedInput(const LogicalOperator &input);
//! Only keys present in every grouping set retain their input values.
bool IsInputGroupKey(const LogicalAggregate &agg, ProjectionIndex col);

// A necessary condition on an output column can be applied to each of these
// inputs. Branches of a UNION ALL are alternatives, never equal to one another.
struct FilterTarget {
	LogicalOperator &input;
	ColumnBinding binding;
	bool through_union;
	vector<const Expression *> projections;

	//! Recompute the projected value from the leaf before testing a predicate.
	unique_ptr<Expression> Value(const LogicalType &leaf_type) const;
};

//! Raw join edges require equal key values. A CTE handoff can evaluate the
//! actual projected expression instead, including a compression or a cast.
vector<FilterTarget> FindFilterTargets(LogicalOperator &root, ColumnBinding output);
//! Trace consumer keys through equivalent inner-join outputs.
vector<FilterTarget> FindCTEFilterTargets(LogicalOperator &root, ColumnBinding output);
//! Sources bounding output values; never use this traversal to delete input rows.
vector<FilterTarget> FindDomainSources(LogicalOperator &root, ColumnBinding output, bool include_row_lookup = false);
vector<FilterTarget> FindPredicateTargets(LogicalOperator &root, ColumnBinding output);

} // namespace duckdb::predicate_transfer_graph
