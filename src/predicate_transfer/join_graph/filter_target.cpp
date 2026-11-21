#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "predicate_transfer/join_graph/filter_target.hpp"
#include "predicate_transfer/join_graph/key_column.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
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

enum class Domain { NONE, KEY, ROW_LOOKUP };

static void Trace(LogicalOperator &op, ColumnBinding binding, bool through_union, vector<FilterTarget> &targets,
                  vector<const Expression *> *projections, Domain domain = Domain::NONE, bool equivalent_keys = false);

static LogicalOperator *FindScanParent(LogicalOperator &op, LogicalGet &scan) {
	for (auto &child : op.children) {
		if (child.get() == &scan) {
			return &op;
		}
		if (auto *parent = FindScanParent(*child, scan)) {
			return parent;
		}
	}
	return nullptr;
}

// A native row-ID lookup returns the same stored tuple as the winning row.
// Its input can bound another stored column without scanning the payload side.
static bool TraceRowLookup(LogicalComparisonJoin &join, ColumnBinding output, bool through_union, bool receiver,
                           vector<FilterTarget> &targets, vector<const Expression *> &projections) {
	if ((join.join_type != JoinType::SEMI && join.join_type != JoinType::INNER) || !join.filter_pushdown ||
	    join.conditions.size() != 1) {
		return false;
	}
	auto &cond = join.conditions[0];
	if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
	    cond.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    cond.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return false;
	}
	auto leaf = [&](ColumnBinding binding) {
		vector<FilterTarget> out;
		vector<const Expression *> direct;
		Trace(*join.children[0], binding, false, out, &direct);
		return out;
	};
	auto result = leaf(output);
	auto ids = leaf(cond.GetLHS().Cast<BoundColumnRefExpression>().Binding());
	if (result.size() != 1 || ids.size() != 1 || result[0].input.type != LogicalOperatorType::LOGICAL_GET ||
	    &result[0].input != &ids[0].input || !result[0].projections.empty() || !ids[0].projections.empty() ||
	    result[0].through_union || ids[0].through_union) {
		return false;
	}
	auto &payload = result[0].input.Cast<LogicalGet>();
	if (!payload.GetColumnIndex(ids[0].binding).IsRowIdColumn()) {
		return false;
	}
	auto &column = payload.GetColumnIndex(result[0].binding);
	if (column.IsVirtualColumn() || column.IsPushdownExtract() || !column.GetChildIndexes().empty()) {
		return false;
	}
	vector<FilterTarget> winners;
	vector<const Expression *> path;
	Trace(*join.children[1], cond.GetRHS().Cast<BoundColumnRefExpression>().Binding(), false, winners, &path,
	      Domain::KEY);
	if (winners.size() != 1 || winners[0].input.type != LogicalOperatorType::LOGICAL_GET || winners[0].through_union ||
	    !winners[0].projections.empty()) {
		return false;
	}
	auto &source = winners[0].input.Cast<LogicalGet>();
	if (source.at_clause || payload.at_clause || !source.GetTable() || !source.GetTable()->IsDuckTable() ||
	    source.GetTable().get() != payload.GetTable().get() ||
	    !source.GetColumnIndex(winners[0].binding).IsRowIdColumn()) {
		return false;
	}
	if (receiver) {
		// Removing entire partitions cannot change their neighbours' winners.
		// Restrict the path above the aggregate to projections: a global
		// limit/window above it can depend on the rows removed here.
		auto *group = join.children[1].get();
		while (group->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			group = group->children[0].get();
		}
		if (group->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			return false;
		}
		auto &aggregate = group->Cast<LogicalAggregate>();
		for (idx_t i = 0; i < aggregate.groups.size(); ++i) {
			vector<FilterTarget> keys;
			vector<const Expression *> direct;
			Trace(aggregate, ColumnBinding(aggregate.group_index, ProjectionIndex(i)), false, keys, &direct);
			if (keys.size() == 1 && &keys[0].input == &source && !keys[0].through_union &&
			    keys[0].projections.empty() && source.GetColumnIndex(keys[0].binding) == column) {
				targets.push_back({source, keys[0].binding, through_union, projections});
				return true;
			}
		}
		return false;
	}
	auto slot = source.TryGetProjectionIndex(column.GetPrimaryIndex());
	if (slot.IsValid() && source.GetColumnIndex(slot) != column) {
		return false;
	}
	const bool visible = slot.IsValid() && (source.projection_ids.empty() ||
	    std::find(source.projection_ids.begin(), source.projection_ids.end(), slot) != source.projection_ids.end());
	if (!visible) {
		auto *parent = FindScanParent(*join.children[1], source);
		if (!parent) {
			return false;
		}
		if (parent->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			auto &input_join = parent->Cast<LogicalComparisonJoin>();
			auto &map = input_join.children[0].get() == &source ? input_join.left_projection_map : input_join.right_projection_map;
			// The extra column is only for SSPT. Preserve the original join output.
			if (map.empty()) {
				auto count = source.GetColumnBindings().size();
				for (idx_t i = 0; i < count; ++i) {
					map.emplace_back(i);
				}
			}
		} else if (parent->type != LogicalOperatorType::LOGICAL_PROJECTION &&
		           parent->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			return false;
		}
		if (!slot.IsValid()) {
			slot = source.AddColumnId(column.GetPrimaryIndex());
		}
		if (!source.projection_ids.empty()) {
			source.projection_ids.push_back(slot);
		}
	}
	source.ResolveOperatorTypes();
	targets.push_back({source, ColumnBinding(source.table_index, slot), through_union, projections});
	return true;
}

static void TraceChoice(LogicalAggregate &agg, idx_t index, idx_t arity, bool through_union,
                        vector<FilterTarget> &targets, vector<const Expression *> *projections) {
	auto &choice = agg.expressions[index]->Cast<BoundAggregateExpression>();
	auto &fun = choice.Function();
	if (fun.GetCatalogName() != "system" || fun.GetSchemaName() != "main") {
		return;
	}
	auto &name = fun.GetName();
	if (name != "arg_max" && name != "arg_min" && name != "arg_max_nulls_last" && name != "arg_min_nulls_last") {
		return;
	}
	if (choice.GetChildren().size() != arity) {
		return;
	}
	auto *value = choice.GetChildren().front().get();
	const Expression *extract = nullptr;
	if (!projections->empty() && value->GetExpressionType() == ExpressionType::BOUND_FUNCTION) {
		auto &pack = value->Cast<BoundFunctionExpression>();
		idx_t field;
		if (pack.Function().GetName() != "struct_pack" || pack.Function().GetCatalogName() != "system" ||
		    projections->back()->GetExpressionType() != ExpressionType::BOUND_FUNCTION ||
		    projections->back()->Cast<BoundFunctionExpression>().Function().GetCatalogName() != "system" ||
		    !TryGetStructExtractChildIndex(projections->back()->Cast<BoundFunctionExpression>(), field) ||
		    field >= pack.GetChildren().size()) {
			return;
		}
		extract = projections->back();
		value = pack.GetChildren()[field].get();
	}
	if (value->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return;
	}
	if (extract) {
		projections->pop_back();
	}
	Trace(*agg.children[0], value->Cast<BoundColumnRefExpression>().Binding(), through_union, targets, projections,
	      Domain::KEY);
	if (extract) {
		projections->push_back(extract);
	}
}

static void Trace(LogicalOperator &op, ColumnBinding binding, bool through_union, vector<FilterTarget> &targets,
                  vector<const Expression *> *projections, Domain domain, bool equivalent_keys) {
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
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_TOP_N:
		if (domain == Domain::NONE) {
			return;
		}
		// The input bounds the output keys, even when only some rows survive.
		Trace(*op.children[0], binding, through_union, targets, projections, domain, equivalent_keys);
		return;
	case LogicalOperatorType::LOGICAL_WINDOW:
		if (domain == Domain::NONE) {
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
	case LogicalOperatorType::LOGICAL_UNNEST: {
		// Each output of arg_min/arg_max with N values came from its payload.
		// This provides a superset for another scan, never a pushdown into the ranking.
		if (binding.table_index != op.Cast<LogicalUnnest>().unnest_index) {
			// UNNEST repeats each input row with its original grouping keys.
			Trace(*op.children[0], binding, through_union, targets, projections, domain, equivalent_keys);
			return;
		}
		if (domain == Domain::NONE || !projections ||
		    op.children[0]->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			return;
		}
		auto &list = *op.expressions[binding.column_index.GetIndex()]->Cast<BoundUnnestExpression>().Child();
		if (list.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return;
		}
		auto input = list.Cast<BoundColumnRefExpression>().Binding();
		auto &agg = op.children[0]->Cast<LogicalAggregate>();
		if (input.table_index != agg.aggregate_index || input.column_index.GetIndex() >= agg.expressions.size()) {
			return;
		}
		TraceChoice(agg, input.column_index.GetIndex(), 3, through_union, targets, projections);
		return;
	}
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_FILTER:
		Trace(*op.children[0], binding, through_union, targets, projections, domain, equivalent_keys);
		return;
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		Trace(*op.children[1], binding, through_union, targets, projections, domain, equivalent_keys);
		return;
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
		if (op.Cast<LogicalAnyJoin>().join_type == JoinType::INNER) {
			for (auto &child : op.children) {
				Trace(*child, binding, through_union, targets, projections, domain, equivalent_keys);
			}
		}
		return;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		if ((domain == Domain::ROW_LOOKUP || domain == Domain::NONE) && projections &&
		    TraceRowLookup(op.Cast<LogicalComparisonJoin>(), binding, through_union, domain == Domain::NONE, targets, *projections)) {
			return;
		}
		if (op.Cast<LogicalComparisonJoin>().join_type == JoinType::SEMI ||
		    op.Cast<LogicalComparisonJoin>().join_type == JoinType::RIGHT_SEMI) {
			auto &join = op.Cast<LogicalComparisonJoin>();
			auto output_side = join.join_type == JoinType::SEMI ? 0 : 1;
			// A matched semi-join key also belongs to the other side's domain.
			if (domain != Domain::NONE) {
				for (auto &cond : join.conditions) {
					if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
						continue;
					}
					auto &key = output_side ? cond.GetRHS() : cond.GetLHS();
					auto &other = output_side ? cond.GetLHS() : cond.GetRHS();
					if (key.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
					    other.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
					    key.Cast<BoundColumnRefExpression>().Binding() == binding) {
						auto before = targets.size();
						Trace(*op.children[1 - output_side], other.Cast<BoundColumnRefExpression>().Binding(),
						      through_union, targets, projections, Domain::KEY, equivalent_keys);
						if (targets.size() != before) {
							return;
						}
					}
				}
			}
			Trace(*op.children[output_side], binding, through_union, targets, projections, domain, equivalent_keys);
			return;
		}
		if (domain != Domain::NONE && op.Cast<LogicalComparisonJoin>().join_type == JoinType::SINGLE) {
			Trace(*op.children[0], binding, through_union, targets, projections, domain, equivalent_keys);
		} else if (projections && (op.Cast<LogicalComparisonJoin>().join_type == JoinType::LEFT ||
		                           op.Cast<LogicalComparisonJoin>().join_type == JoinType::RIGHT)) {
			// Only a preserved input can receive. For ordinary equality, NULL
			// extension adds no matching key to the other input's domain.
			auto side = op.Cast<LogicalComparisonJoin>().join_type == JoinType::LEFT ? 0 : 1;
			Trace(*op.children[side], binding, through_union, targets, projections, domain, equivalent_keys);
			if (domain != Domain::NONE && projections->empty()) {
				Trace(*op.children[1 - side], binding, through_union, targets, projections, domain, equivalent_keys);
			}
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
						Trace(*op.children[side], side ? rhs : lhs, through_union, targets, projections, Domain::NONE,
						      true);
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
		if (domain != Domain::NONE && projections && binding.table_index == agg.aggregate_index &&
		    col.GetIndex() < agg.expressions.size()) {
			TraceChoice(agg, col.GetIndex(), 2, through_union, targets, projections);
			return;
		}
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
	Trace(root, output, false, result, &projections, Domain::NONE, true);
	return result;
}

vector<FilterTarget> FindDomainSources(LogicalOperator &root, ColumnBinding output, bool include_row_lookup) {
	vector<FilterTarget> result;
	vector<const Expression *> projections;
	Trace(root, output, false, result, &projections, include_row_lookup ? Domain::ROW_LOOKUP : Domain::KEY);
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
