#include "duckdb/planner/column_binding_map.hpp"
#include "predicate_transfer/count_domain.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/data_table.hpp"

namespace duckdb {
const BoundColumnRefExpression *GetDistinctCountColumn(const BoundAggregateExpression &count) {
	auto &args = count.GetChildren();
	auto &fn = count.Function();
	if (!count.IsDistinct() || args.size() != 1 || count.StateExportMode() != AggregateStateExportMode::NONE ||
	    fn.GetCatalogName() != "system" || fn.GetSchemaName() != "main" || fn.GetName() != "count" ||
	    args[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}
	return &args[0]->Cast<BoundColumnRefExpression>();
}

namespace {
struct CountDomains {
	unordered_map<idx_t, LogicalGet *> scans;
	unordered_map<idx_t, vector<ColumnBinding>> cte_columns;
	column_binding_map_t<int64_t> upper;

	void Copy(ColumnBinding from, ColumnBinding to) {
		auto it = upper.find(from);
		if (it != upper.end()) {
			upper.emplace(to, it->second);
		}
	}
};

// COUNT DISTINCT over an unmodified stored column cannot exceed the number of
// stored rows, including when other join inputs multiply each row.
static void RecordCountBounds(LogicalAggregate &group, CountDomains &domain) {
	for (idx_t i = 0; i < group.expressions.size(); ++i) {
		auto &count = group.expressions[i]->Cast<BoundAggregateExpression>();
		auto *column = GetDistinctCountColumn(count);
		if (!column || column->Depth() || count.GetReturnType() != LogicalType::BIGINT) {
			continue;
		}
		auto scan = domain.scans.find(column->Binding().table_index.index);
		if (scan == domain.scans.end()) {
			continue;
		}
		auto table = scan->second->GetTable();
		if (table && table->IsDuckTable() && !scan->second->at_clause &&
		    scan->second->function.GetName() == "seq_scan" && table->GetStorage().GetAttached().IsReadOnly()) {
			auto rows = table->GetStorage().GetTotalRows();
			if (rows <= idx_t(NumericLimits<int64_t>::Maximum())) {
				domain.upper.emplace(ColumnBinding(group.aggregate_index, ProjectionIndex(i)), int64_t(rows));
			}
		}
	}
}

static bool IsCountComparisonTarget(const Expression &expr) {
	if (expr.GetReturnType() != LogicalType::BIGINT) {
		return false;
	}
	auto *column = &expr;
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_CAST) {
		column = &BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>());
		if (!column->GetReturnType().IsIntegral() ||
		    BoundCastExpression::CastCanThrow(column->GetReturnType(), expr.GetReturnType(), false) ||
		    expr.IsVolatile()) {
			return false;
		}
	}
	return column->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
	       !column->Cast<BoundColumnRefExpression>().Depth();
}

static void ApplyCountJoinBounds(LogicalComparisonJoin &join, const CountDomains &domain) {
	if (join.join_type != JoinType::INNER && join.join_type != JoinType::LEFT && join.join_type != JoinType::RIGHT) {
		return;
	}
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		for (idx_t side = 0; side < 2; ++side) {
			if ((join.join_type == JoinType::LEFT && side == 1) || (join.join_type == JoinType::RIGHT && side == 0)) {
				continue;
			}
			auto &source = side ? condition.GetRHS() : condition.GetLHS();
			auto &target = side ? condition.GetLHS() : condition.GetRHS();
			if (source.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF || !IsCountComparisonTarget(target)) {
				continue;
			}
			auto &ref = source.Cast<BoundColumnRefExpression>();
			auto it = domain.upper.find(ref.Binding());
			if (ref.Depth() || it == domain.upper.end()) {
				continue;
			}
			auto predicate =
			    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHANOREQUALTO, target.Copy(),
			                                      make_uniq<BoundConstantExpression>(Value::BIGINT(it->second)));
			auto filter = make_uniq<LogicalFilter>(std::move(predicate));
			auto &input = join.children[1 - side];
			filter->children.push_back(std::move(input));
			input = std::move(filter);
		}
	}
}

static void BoundDistinctCountJoins(LogicalOperator &op, CountDomains &domain) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		domain.cte_columns.emplace(cte.table_index.index, cte.children[0]->GetColumnBindings());
	}
	for (auto &child : op.children) {
		BoundDistinctCountJoins(*child, domain);
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		domain.scans.emplace(get.table_index.index, &get);
		break;
	}
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		RecordCountBounds(op.Cast<LogicalAggregate>(), domain);
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = op.Cast<LogicalProjection>();
		for (idx_t i = 0; i < projection.expressions.size(); ++i) {
			auto &expr = *projection.expressions[i];
			if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
				auto &ref = expr.Cast<BoundColumnRefExpression>();
				if (!ref.Depth()) {
					domain.Copy(ref.Binding(), ColumnBinding(projection.table_index, ProjectionIndex(i)));
				}
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto &ref = op.Cast<LogicalCTERef>();
		auto it = domain.cte_columns.find(ref.cte_index.index);
		if (it != domain.cte_columns.end()) {
			auto out = ref.GetColumnBindings();
			if (out.size() == it->second.size()) {
				for (idx_t i = 0; i < out.size(); ++i) {
					domain.Copy(it->second[i], out[i]);
				}
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		if (!domain.upper.empty()) {
			ApplyCountJoinBounds(op.Cast<LogicalComparisonJoin>(), domain);
		}
		break;
	default:
		break;
	}
}

} // namespace

void PropagateDistinctCountBounds(LogicalOperator &plan) {
	CountDomains domains;
	BoundDistinctCountJoins(plan, domains);
}
} // namespace duckdb
