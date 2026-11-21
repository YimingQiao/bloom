#include "predicate_transfer/grouped_order_optimizer.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

namespace duckdb {

static const BoundColumnRefExpression *OrderColumn(const Expression &expr) {
	if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &col = expr.Cast<BoundColumnRefExpression>();
	return col.Depth() == 0 ? &col : nullptr;
}

static LogicalOperator *FollowOrderProjection(LogicalOperator &op, vector<ColumnBinding> &columns) {
	auto &projection = op.Cast<LogicalProjection>();
	for (auto &binding : columns) {
		auto index = binding.column_index.GetIndex();
		if (binding.table_index != projection.table_index || index >= projection.expressions.size()) {
			return nullptr;
		}
		auto *ref = OrderColumn(*projection.expressions[index]);
		if (!ref) {
			return nullptr;
		}
		binding = ref->Binding();
	}
	return op.children[0].get();
}

// For a fixed row on one side of a cross product, the other side's
// lexicographic ordering is unchanged. Its first limit+offset candidates
// therefore suffice, even when the outer sort keys from both inputs alternate.
void BoundOrderedProducts(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		BoundOrderedProducts(context, *child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_TOP_N) {
		return;
	}
	auto &top = op.Cast<LogicalTopN>();
	if (!top.limit || top.unpruned_offset.IsValid() || top.offset > NumericLimits<idx_t>::Maximum() - top.limit) {
		return;
	}
	const auto count = top.limit + top.offset;
	auto *product = top.children[0].get();
	while (product->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		product = product->children[0].get();
	}
	// A preserved row produces at least one output, even with no match.
	// If all sort keys come from that side, its first offset + limit rows
	// suffice for the final TopN. Keep the full nullable side.
	optional_idx preserved;
	if (product->type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
		auto &join = product->Cast<LogicalAnyJoin>();
		if ((join.join_type != JoinType::LEFT && join.join_type != JoinType::RIGHT) ||
		    !join.condition || join.condition->IsVolatile() || join.condition->CanThrow() ||
		    join.condition->HasSubquery() || join.HasProjectionMap()) {
			return;
		}
		preserved = join.join_type == JoinType::LEFT ? 0 : 1;
	}
	if ((!preserved.IsValid() && product->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) ||
	    product->children[0]->EstimateCardinality(context) <= count ||
	    product->children[1]->EstimateCardinality(context) <= count) {
		return;
	}
	product = top.children[0].get();
	vector<ColumnBinding> keys;
	for (auto &order : top.orders) {
		auto *col = OrderColumn(*order.expression);
		if (!col) {
			return;
		}
		keys.push_back(col->Binding());
	}
	while (product->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		for (auto &expr : product->expressions) {
			if (expr->IsVolatile() || expr->CanThrow()) {
				return;
			}
		}
		product = FollowOrderProjection(*product, keys);
		if (!product) {
			return;
		}
	}
	vector<BoundOrderByNode> orders[2];
	auto left = product->children[0]->GetColumnBindings();
	auto right = product->children[1]->GetColumnBindings();
	for (idx_t i = 0; i < keys.size(); ++i) {
		bool on_left = std::find(left.begin(), left.end(), keys[i]) != left.end();
		if (on_left == (std::find(right.begin(), right.end(), keys[i]) != right.end())) {
			return;
		}
		auto &order = top.orders[i];
		orders[on_left ? 0 : 1].emplace_back(order.type, order.null_order,
		    make_uniq<BoundColumnRefExpression>(order.expression->GetReturnType(), keys[i]));
	}
	if (preserved.IsValid() && !orders[1 - preserved.GetIndex()].empty()) {
		return;
	}
	for (idx_t side = 0; side < 2; ++side) {
		auto &child = product->children[side];
		if (orders[side].empty() || child->type == LogicalOperatorType::LOGICAL_TOP_N) {
			continue;
		}
		auto bound = make_uniq<LogicalTopN>(std::move(orders[side]), count, 0);
		bound->children.push_back(std::move(child));
		bound->SetEstimatedCardinality(count);
		bound->ResolveOperatorTypes();
		child = std::move(bound);
	}
}

} // namespace duckdb
