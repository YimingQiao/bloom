#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "predicate_transfer/join_graph/filter_target.hpp"
#include "predicate_transfer/join_graph/key_column.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

namespace duckdb::predicate_transfer_graph {

bool IsGroupedInput(const LogicalOperator &input) {
	auto *op = &input;
	while (op->type == LogicalOperatorType::LOGICAL_PROJECTION || op->type == LogicalOperatorType::LOGICAL_FILTER) {
		op = op->children.front().get();
	}
	return op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
}

bool IsInputGroupKey(const LogicalAggregate &agg, ProjectionIndex col) {
	return col.GetIndex() < agg.groups.size() &&
	       std::all_of(agg.grouping_sets.begin(), agg.grouping_sets.end(),
	                   [&](const GroupingSet &set) { return set.count(col) != 0; });
}

static bool IsValuePreservingCast(const Expression &expr) {
	return expr.GetExpressionType() == ExpressionType::OPERATOR_CAST &&
	       BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>()).GetExpressionType() ==
	           ExpressionType::BOUND_COLUMN_REF &&
	       FindKeyColumn(expr);
}

// DuckDB may encode a group key below an aggregate and decode it above.
// Cancel only matching codecs (including their constant offset); executing a
// storage codec on rows outside its original subtree can violate its range.
static bool StorageRoundTrip(const Expression &encoded, const Expression &decoded) {
	if (encoded.GetExpressionType() != ExpressionType::BOUND_FUNCTION ||
	    decoded.GetExpressionType() != ExpressionType::BOUND_FUNCTION) {
		return false;
	}
	auto &enc = encoded.Cast<BoundFunctionExpression>();
	auto &dec = decoded.Cast<BoundFunctionExpression>();
	const auto &e = enc.Function().GetName().GetIdentifierName();
	const auto &d = dec.Function().GetName().GetIdentifierName();
	const bool matching =
	    (StringUtil::StartsWith(e, "__internal_compress_string_") && d == "__internal_decompress_string") ||
	    (StringUtil::StartsWith(e, "__internal_compress_integral_") &&
	     StringUtil::StartsWith(d, "__internal_decompress_integral_"));
	auto &args = enc.GetChildren();
	auto &other = dec.GetChildren();
	if (!matching || args.empty() || args.size() != other.size() ||
	    args[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    other[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    args[0]->GetReturnType() != dec.GetReturnType() || other[0]->GetReturnType() != enc.GetReturnType()) {
		return false;
	}
	for (idx_t i = 1; i < args.size(); ++i) {
		if (args[i]->GetExpressionType() != ExpressionType::VALUE_CONSTANT || !args[i]->Equals(*other[i])) {
			return false;
		}
	}
	return true;
}

static bool CanReplay(const Expression &expr) {
	bool safe = !expr.CanThrow();
	ExpressionIterator::VisitExpression<BoundFunctionExpression>(expr, [&](const auto &fun) {
		const auto &name = fun.Function().GetName().GetIdentifierName();
		safe &= !fun.RequiresOrderedExecution() && !StringUtil::StartsWith(name, "__internal_compress_") &&
		        !StringUtil::StartsWith(name, "__internal_decompress_");
	});
	return safe;
}

unique_ptr<Expression> FilterTarget::Value(const LogicalType &leaf_type) const {
	unique_ptr<Expression> value = make_uniq<BoundColumnRefExpression>(leaf_type, binding);
	if (projections.empty() || (projections.front()->GetReturnType() == leaf_type &&
	                            std::all_of(projections.begin(), projections.end(),
	                                        [](const Expression *expr) { return IsValuePreservingCast(*expr); }))) {
		return value;
	}
	for (auto it = projections.rbegin(); it != projections.rend(); ++it) {
		if (it + 1 != projections.rend() && StorageRoundTrip(**it, **(it + 1))) {
			++it;
			continue;
		}
		if (!CanReplay(**it)) {
			return nullptr;
		}
		auto expanded = (*it)->Copy();
		bool compatible = false;
		ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(expanded, [&](auto &col, auto &expr) {
			compatible = value && col.GetReturnType() == value->GetReturnType();
			if (compatible) {
				expr = std::move(value);
			}
		});
		if (!compatible) {
			return nullptr;
		}
		value = std::move(expanded);
	}
	return value;
}

// A scalar expression over one input column can be recomputed before the
// producer join/group. Reuse the expression itself, including bind data.
static const BoundColumnRefExpression *SingleInput(const Expression &expr) {
	// DuckDB's range-proven compression casts may still carry the generic
	// cast function's error mode. The existing key proof covers this case.
	const bool proven_cast = IsValuePreservingCast(expr);
	if (expr.IsVolatile() || (expr.CanThrow() && !proven_cast) || expr.HasSubquery() || expr.HasParameter() ||
	    !expr.IsConsistent()) {
		return nullptr;
	}
	const BoundColumnRefExpression *input = nullptr;
	bool valid = true;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(expr, [&](auto &) { valid = false; });
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const auto &col) {
		valid &= !input && !col.Depth();
		input = &col;
	});
	return valid ? input : nullptr;
}

static void Trace(LogicalOperator &op, ColumnBinding binding, bool through_union, vector<FilterTarget> &targets,
                  vector<const Expression *> *projections, bool domain = false, bool equivalent_keys = false) {
	auto outputs = op.GetColumnBindings();
	auto found = std::find(outputs.begin(), outputs.end(), binding);
	if (found == outputs.end()) {
		return;
	}
	const Expression *key = nullptr;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_CTE_REF:
		targets.push_back({op, binding, through_union, projections ? *projections : vector<const Expression *> {}});
		return;
	case LogicalOperatorType::LOGICAL_WINDOW:
		if (!domain) {
			// A receiver must remove whole partitions of every window. A
			// global window has no partition key and blocks the transfer.
			for (auto &expr : op.expressions) {
				const auto &parts = expr->Cast<BoundWindowExpression>().Partitions();
				if (std::none_of(parts.begin(), parts.end(), [&](const unique_ptr<Expression> &part) {
					    return part->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
					           part->Cast<BoundColumnRefExpression>().Binding() == binding;
				    })) {
					return;
				}
			}
		}
		Trace(*op.children[0], binding, through_union, targets, projections, domain, equivalent_keys);
		return;
	case LogicalOperatorType::LOGICAL_FILTER:
		Trace(*op.children[0], binding, through_union, targets, projections, domain, equivalent_keys);
		return;
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		Trace(*op.children[1], binding, through_union, targets, projections, domain, equivalent_keys);
		return;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		if (domain && op.Cast<LogicalComparisonJoin>().join_type == JoinType::SINGLE) {
			Trace(*op.children[0], binding, through_union, targets, projections, domain, equivalent_keys);
		} else if (projections && (op.Cast<LogicalComparisonJoin>().join_type == JoinType::LEFT ||
		                    op.Cast<LogicalComparisonJoin>().join_type == JoinType::RIGHT)) {
			// A predicate on the preserved input can be pushed below an outer join.
			auto side = op.Cast<LogicalComparisonJoin>().join_type == JoinType::LEFT ? 0 : 1;
			Trace(*op.children[side], binding, through_union, targets, projections, domain, equivalent_keys);
		} else if (op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER) {
			for (auto &child : op.children) {
				Trace(*child, binding, through_union, targets, projections, domain, equivalent_keys);
			}
			if (equivalent_keys) {
				// On the output of an inner join both matched keys carry the
				// same value. Follow each into its own aggregate/CTE consumer.
				for (auto &cond : op.Cast<LogicalComparisonJoin>().conditions) {
					if (!cond.IsComparison() ||
					    (cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
					     cond.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) ||
					    cond.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
					    cond.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
						continue;
					}
					auto lhs = cond.GetLHS().Cast<BoundColumnRefExpression>().Binding();
					auto rhs = cond.GetRHS().Cast<BoundColumnRefExpression>().Binding();
					if (binding == lhs || binding == rhs) {
						auto side = binding == lhs ? 1 : 0;
						Trace(*op.children[side], side ? rhs : lhs, through_union, targets, projections,
						      false, true);
					}
				}
			}
		}
		return;
	case LogicalOperatorType::LOGICAL_UNION: {
		if (!op.Cast<LogicalSetOperation>().setop_all) {
			return;
		}
		idx_t slot = static_cast<idx_t>(found - outputs.begin());
		for (auto &child : op.children) {
			auto columns = child->GetColumnBindings();
			if (slot < columns.size()) {
				Trace(*child, columns[slot], true, targets, projections, domain, equivalent_keys);
			}
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION:
		key = op.expressions[found - outputs.begin()].get();
		break;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &agg = op.Cast<LogicalAggregate>();
		auto col = binding.column_index;
		if (binding.table_index != agg.group_index || !IsInputGroupKey(agg, col)) {
			return;
		}
		key = agg.groups[col.GetIndex()].get();
		break;
	}
	default:
		return;
	}
	if (projections && key->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		if (auto col = SingleInput(*key)) {
			projections->push_back(key);
			Trace(*op.children[0], col->Binding(), through_union, targets, projections, domain, equivalent_keys);
			projections->pop_back();
		}
		return;
	}
	// Preserve key values, not merely equality. An offset compression, a
	// rounded cast or a computed key cannot reuse the incoming filter object.
	while (key->GetExpressionType() == ExpressionType::OPERATOR_CAST && FindKeyColumn(*key)) {
		key = &BoundCastExpression::Child(key->Cast<BoundFunctionExpression>());
	}
	if (key->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		auto &ref = key->Cast<BoundColumnRefExpression>();
		if (!ref.Depth()) {
			Trace(*op.children[0], ref.Binding(), through_union, targets, projections, domain, equivalent_keys);
		}
	}
}

vector<FilterTarget> FindCTEFilterTargets(LogicalOperator &root, ColumnBinding output) {
	vector<FilterTarget> result;
	vector<const Expression *> projections;
	Trace(root, output, false, result, &projections, false, true);
	return result;
}

vector<FilterTarget> FindDomainSources(LogicalOperator &root, ColumnBinding output) {
	vector<FilterTarget> result;
	vector<const Expression *> projections;
	Trace(root, output, false, result, &projections, true);
	return result;
}

vector<FilterTarget> FindFilterTargets(LogicalOperator &root, ColumnBinding output) {
	vector<FilterTarget> result;
	Trace(root, output, false, result, nullptr);
	return result;
}

vector<FilterTarget> FindPredicateTargets(LogicalOperator &root, ColumnBinding output) {
	vector<FilterTarget> result;
	vector<const Expression *> projections;
	Trace(root, output, false, result, &projections);
	return result;
}

} // namespace duckdb::predicate_transfer_graph
