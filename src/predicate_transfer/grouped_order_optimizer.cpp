#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_dependent_join.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "predicate_transfer/grouped_order_optimizer.hpp"
#include "predicate_transfer/table_operator_manager.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/window_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {
namespace {
using OrderCTEs = unordered_map<idx_t, LogicalOperator *>;

static const BoundColumnRefExpression *OrderColumn(const Expression &expr) {
	if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &col = expr.Cast<BoundColumnRefExpression>();
	return col.Depth() == 0 ? &col : nullptr;
}

using CTEUses = unordered_map<idx_t, idx_t>;

struct RankedColumn {
	LogicalWindow *window = nullptr;
	idx_t index = 0;
	ColumnBinding order_key;
};

static LogicalOperator *FollowOrderBindings(LogicalOperator &op, vector<ColumnBinding> &columns, const OrderCTEs &ctes,
                                            const CTEUses *exclusive) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION: {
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
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto &ref = op.Cast<LogicalCTERef>();
		auto it = ctes.find(ref.cte_index.index);
		if (it == ctes.end() || (exclusive && exclusive->at(ref.cte_index.index) != 1)) {
			return nullptr;
		}
		auto outputs = it->second->GetColumnBindings();
		for (auto &binding : columns) {
			auto index = binding.column_index.GetIndex();
			if (binding.table_index != ref.table_index || index >= outputs.size()) {
				return nullptr;
			}
			binding = outputs[index];
		}
		return it->second;
	}
	default:
		return nullptr;
	}
}

// Trace rank and, optionally, its ordering key along the same preserved rows.
// Narrowing the rank input also requires exclusive use of every reference on
// this path. Removing a redundant ORDER BY key never changes the window.
static RankedColumn TraceRank(LogicalOperator &op, vector<ColumnBinding> columns, const OrderCTEs &ctes,
                              const CTEUses *exclusive = nullptr, bool require_preserved_rows = false) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_WINDOW: {
		auto &window = op.Cast<LogicalWindow>();
		auto index = columns[0].column_index.GetIndex();
		if (columns[0].table_index != window.window_index || index >= window.expressions.size()) {
			return {};
		}
		return {&window, index, columns.size() == 2 ? columns[1] : ColumnBinding()};
	}
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto *input = FollowOrderBindings(op, columns, ctes, exclusive);
		return input ? TraceRank(*input, std::move(columns), ctes, exclusive, require_preserved_rows) : RankedColumn {};
	}
	case LogicalOperatorType::LOGICAL_FILTER:
		if (require_preserved_rows) {
			return {};
		}
		return TraceRank(*op.children[0], std::move(columns), ctes, exclusive, require_preserved_rows);
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto type = op.Cast<LogicalComparisonJoin>().join_type;
		if (require_preserved_rows && type != JoinType::LEFT && type != JoinType::RIGHT) {
			return {};
		}
		if (type == JoinType::LEFT || type == JoinType::INNER) {
			auto result = TraceRank(*op.children[0], columns, ctes, exclusive, require_preserved_rows);
			if (result.window) {
				return result;
			}
		}
		if (type == JoinType::RIGHT || type == JoinType::INNER) {
			return TraceRank(*op.children[1], std::move(columns), ctes, exclusive, require_preserved_rows);
		}
		return {};
	}
	default:
		return {};
	}
}

// Each rewrite admits different ranking functions, but all require an
// unmodified built-in function without argument ordering.
static bool IsBuiltinRank(const BoundWindowExpression &window, std::initializer_list<const char *> names) {
	auto &fn = window.WindowFunction();
	return fn && fn->GetCatalogName() == "system" && fn->GetSchemaName() == "main" && window.ArgOrders().empty() &&
	       std::any_of(names.begin(), names.end(), [&](const char *name) { return fn->GetName() == name; });
}

static bool SameRankOrder(LogicalOperator &op, ColumnBinding rank, ColumnBinding key, const BoundOrderByNode &sort,
                          const OrderCTEs &ctes) {
	auto result = TraceRank(op, {rank, key}, ctes);
	if (!result.window) {
		return false;
	}
	auto &expr = result.window->expressions[result.index]->Cast<BoundWindowExpression>();
	if (!IsBuiltinRank(expr, {"rank", "dense_rank"}) || !expr.Partitions().empty() || expr.OrderBy().size() != 1) {
		return false;
	}
	auto &order = expr.OrderBy()[0];
	auto *col = OrderColumn(*order.expression);
	return col && col->Binding() == result.order_key && order.type == sort.type && order.null_order == sort.null_order;
}

static bool IsLiteral(const Expression &expr) {
	return expr.GetExpressionType() == ExpressionType::VALUE_CONSTANT ||
	       (expr.GetExpressionType() == ExpressionType::OPERATOR_CAST &&
	        BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>()).GetExpressionType() ==
	            ExpressionType::VALUE_CONSTANT);
}

struct GroupOrderSource {
	LogicalGet *scan = nullptr;
	ColumnBinding key;
	vector<pair<ColumnBinding, Value>> filters;
	bool use_scan_bound = false;
};

// Every row of a preserved join input survives. A grouping that includes
// its primary key produces at least one separate group for each such row.
static GroupOrderSource PreservedOrderColumn(ClientContext &context, LogicalOperator &op, ColumnBinding key) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (key.table_index == get.table_index && key.column_index.GetIndex() < get.GetColumnIds().size() &&
		    get.function.GetName() == "seq_scan" && get.GetTable() && get.GetTable()->IsDuckTable() && !get.at_clause &&
		    !get.table_filters.HasFilters() && !get.extra_info.sample_options && get.scan_partition_indices.empty() &&
		    !get.dynamic_filters && !get.has_pushed_projection && get.projected_input.empty() &&
		    get.extra_info.file_filters.empty()) {
			return {&get, key};
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		auto result = PreservedOrderColumn(context, *op.children[0], key);
		if (!result.scan) {
			return {};
		}
		for (auto &predicate : op.expressions) {
			const Expression *lhs = nullptr, *rhs = nullptr;
			if (predicate->GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
				auto &cmp = predicate->Cast<BoundFunctionExpression>();
				lhs = &BoundComparisonExpression::Left(cmp);
				rhs = &BoundComparisonExpression::Right(cmp);
			} else if (predicate->GetExpressionType() == ExpressionType::COMPARE_IN &&
			           predicate->GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
				auto &args = predicate->Cast<BoundOperatorExpression>().GetChildren();
				if (args.size() < 2 ||
				    !std::all_of(args.begin() + 1, args.end(), [](auto &arg) { return IsLiteral(*arg); })) {
					return {};
				}
				// Any member gives genuine witnesses. A subset is sufficient.
				lhs = args[0].get();
				rhs = args[1].get();
			} else {
				return {};
			}
			const Expression *raw = lhs;
			if (lhs->GetExpressionType() == ExpressionType::OPERATOR_CAST) {
				if (lhs->IsVolatile() || !lhs->IsConsistent()) {
					return {};
				}
				raw = &BoundCastExpression::Child(lhs->Cast<BoundFunctionExpression>());
				if (!raw->GetReturnType().IsIntegral() || !lhs->GetReturnType().IsIntegral() ||
				    !BoundCastExpression::CastIsInvertible(raw->GetReturnType(), lhs->GetReturnType()) ||
				    BoundCastExpression::CastCanThrow(raw->GetReturnType(), lhs->GetReturnType(), false)) {
					return {};
				}
			}
			auto *col = OrderColumn(*raw);
			if (!col || col->Binding().table_index != result.scan->table_index || !col->GetReturnType().IsIntegral() ||
			    rhs->GetReturnType() != lhs->GetReturnType() || !rhs->IsFoldable() || rhs->IsVolatile() ||
			    !IsLiteral(*rhs)) {
				return {};
			}
			Value literal;
			if (!ExpressionExecutor::TryEvaluateScalar(context, *rhs, literal) || literal.IsNull()) {
				return {};
			}
			auto constant = literal.TryCastAs(context, col->GetReturnType());
			if (!constant) {
				return {};
			}
			if (lhs != raw) {
				auto cast = lhs->Copy();
				BoundCastExpression::ChildMutable(cast->Cast<BoundFunctionExpression>()) =
				    make_uniq<BoundConstantExpression>(*constant);
				Value projected;
				if (!ExpressionExecutor::TryEvaluateScalar(context, *cast, projected) || projected.IsNull() ||
				    projected != literal) {
					return {};
				}
			}
			result.filters.emplace_back(col->Binding(), std::move(*constant));
		}
		return result;
	} else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto type = op.Cast<LogicalComparisonJoin>().join_type;
		if (type == JoinType::LEFT || type == JoinType::RIGHT) {
			return PreservedOrderColumn(context, *op.children[type == JoinType::LEFT ? 0 : 1], key);
		}
	}
	return {};
}

// Separate DISTINCT inputs may multiply before the aggregate removes
// duplicates. A cutoff on the preserved keys need not reduce that product
// proportionally, especially for frequently referenced keys.
static bool HasDistinctInputsFromDifferentTables(const LogicalAggregate &aggregate) {
	optional_idx first_table;
	for (auto &expr : aggregate.expressions) {
		auto &aggr = expr->Cast<BoundAggregateExpression>();
		if (!aggr.IsDistinct()) {
			continue;
		}
		for (auto &arg : aggr.GetChildren()) {
			auto col = OrderColumn(*arg);
			if (!col) {
				continue;
			}
			auto table = col->Binding().table_index.index;
			if (first_table.IsValid() && first_table.GetIndex() != table) {
				return true;
			}
			first_table = table;
		}
	}
	return false;
}

static GroupOrderSource FindGroupedOrderSource(ClientContext &context, LogicalOperator &op, ColumnBinding key,
                                               const OrderCTEs &ctes, const CTEUses *uses = nullptr) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION || op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		vector<ColumnBinding> columns {key};
		if (auto *input = FollowOrderBindings(op, columns, ctes, nullptr)) {
			auto result = FindGroupedOrderSource(context, *input, columns.front(), ctes, uses);
			if (result.use_scan_bound && op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
				auto ref = uses->find(op.Cast<LogicalCTERef>().cte_index.index);
				result.use_scan_bound = ref != uses->end() && ref->second == 1;
			}
			return result;
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &agg = op.Cast<LogicalAggregate>();
		if (key.table_index != agg.group_index || key.column_index.GetIndex() >= agg.groups.size() ||
		    agg.grouping_sets.size() > 1 || !agg.grouping_functions.empty() ||
		    (!agg.grouping_sets.empty() && agg.grouping_sets.front().size() != agg.groups.size())) {
			return {};
		}
		auto *sort = OrderColumn(*agg.groups[key.column_index.GetIndex()]);
		auto *joins = op.children[0].get();
		while (joins->type == LogicalOperatorType::LOGICAL_FILTER) {
			joins = joins->children[0].get();
		}
		if (!sort || joins->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			return {};
		}
		auto source = PreservedOrderColumn(context, *op.children[0], sort->Binding());
		for (auto &group : agg.groups) {
			auto *id = OrderColumn(*group);
			if (id && source.scan && TableOperatorManager::IsPrimaryKeyColumn(*source.scan, id->Binding())) {
				source.use_scan_bound = uses && HasDistinctInputsFromDifferentTables(agg);
				return source;
			}
		}
	}
	return {};
}

// Retain the best qualifying values from one physical row group. Its rows
// witness a safe inclusive cutoff even when the global top rows lie elsewhere.
template <class T>
static Value ReadCutoff(ClientContext &context, DataTable &storage, const vector<StorageIndex> &slots,
                        const vector<LogicalType> &types, const vector<pair<idx_t, Value>> &filters, idx_t limit_count,
                        bool desc, idx_t start, idx_t count) {
	TableScanState state;
	auto &txn = DuckTransaction::Get(context, storage.GetAttached());
	auto &type = types.front();
	state.Initialize(slots);
	storage.GetRowGroupCollection()->InitializeScanWithOffset(context, state.table_state, slots, start, start + count);
	DataChunk chunk;
	chunk.Initialize(context, types);
	vector<T> best;
	best.reserve(limit_count);
	auto better = [&](T a, T b) {
		return desc ? a > b : a < b;
	};
	for (;;) {
		chunk.Reset();
		if (!state.table_state.Scan(txn, chunk)) {
			break;
		}
		UnifiedVectorFormat data;
		chunk.data[0].ToUnifiedFormat(data);
		auto values = UnifiedVectorFormat::GetData<T>(data);
		for (idx_t i = 0; i < chunk.size(); ++i) {
			auto index = data.sel->get_index(i);
			if (!data.validity.RowIsValid(index)) {
				continue;
			}
			auto value = values[index];
			if ((best.size() == limit_count && !better(value, best.front())) ||
			    std::any_of(filters.begin(), filters.end(), [&](const auto &condition) {
				    auto actual = chunk.GetValue(condition.first, i);
				    return actual.IsNull() || actual != condition.second;
			    })) {
				continue;
			}
			if (best.size() < limit_count) {
				best.push_back(value);
				if (best.size() == limit_count) {
					std::make_heap(best.begin(), best.end(), better);
				}
			} else {
				std::pop_heap(best.begin(), best.end(), better);
				best.back() = value;
				std::push_heap(best.begin(), best.end(), better);
			}
		}
	}
	if (best.size() < limit_count) {
		return Value(type);
	}
	Vector out(type);
	FlatVector::GetDataMutable<T>(out)[0] = best.front();
	return out.GetValue(0);
}

static void AddWitnessBound(ClientContext &context, unique_ptr<LogicalOperator> &input, const BoundOrderByNode &order,
                            idx_t limit_count, const OrderCTEs &ctes, const CTEUses &uses) {
	if (!limit_count || limit_count > STANDARD_VECTOR_SIZE) {
		return;
	}
	auto *col = OrderColumn(*order.expression);
	if (!col || order.null_order != OrderByNullType::NULLS_LAST ||
	    (order.type != OrderType::DESCENDING && order.type != OrderType::ASCENDING)) {
		return;
	}
	auto source = FindGroupedOrderSource(context, *input, col->Binding(), ctes, &uses);
	if (!source.scan || input->HasSideEffects()) {
		return;
	}
	auto &get = *source.scan;
	auto &table = *get.GetTable();
	auto &storage = table.GetStorage();
	auto column = get.GetColumnIndex(source.key);
	StorageIndex slot;
	auto &type = col->GetReturnType();
	if (!storage.GetAttached().IsReadOnly() || !get.TryGetStorageIndex(column, slot) || column.HasChildren() ||
	    column.IsVirtualColumn() || column.HasType() || get.GetColumnType(column) != type ||
	    (!type.IsIntegral() && type.id() != LogicalTypeId::DATE && type.id() != LogicalTypeId::TIMESTAMP)) {
		return;
	}
	bool desc = order.type == OrderType::DESCENDING;
	// Zone maps choose a promising group. They never supply the cutoff itself.
	idx_t start = 0, count = 0;
	Value best;
	for (auto &partition : storage.GetPartitionStats(context)) {
		auto &group = partition.partition_row_group;
		if (!group || !partition.row_start.IsValid() || partition.count_type != CountType::COUNT_EXACT ||
		    partition.count < limit_count || group->HasPendingWrites() || !group->MinMaxIsExact(slot)) {
			continue;
		}
		auto stats = group->GetColumnStatistics(slot);
		if (!stats || !NumericStats::HasMinMax(*stats)) {
			continue;
		}
		auto extreme = desc ? NumericStats::Max(*stats) : NumericStats::Min(*stats);
		if (best.IsNull() || (desc ? extreme > best : extreme < best)) {
			best = std::move(extreme);
			start = partition.row_start.GetIndex();
			count = partition.count;
		}
	}
	if (!count) {
		return;
	}
	vector<StorageIndex> slots {slot};
	vector<LogicalType> types {type};
	vector<pair<idx_t, Value>> filters;
	for (auto &filter : source.filters) {
		if (filter.first.column_index.GetIndex() >= get.GetColumnIds().size()) {
			return;
		}
		auto id = get.GetColumnIndex(filter.first);
		StorageIndex storage_id;
		if (id.HasChildren() || id.IsVirtualColumn() || id.HasType() || !get.TryGetStorageIndex(id, storage_id) ||
		    get.GetColumnType(id) != filter.second.type()) {
			return;
		}
		auto it = std::find(slots.begin(), slots.end(), storage_id);
		auto pos = idx_t(it - slots.begin());
		if (it == slots.end()) {
			slots.push_back(storage_id);
			types.push_back(filter.second.type());
		}
		filters.emplace_back(pos, filter.second);
	}
	Value cutoff;
	switch (type.InternalType()) {
	case PhysicalType::INT8:
		cutoff = ReadCutoff<int8_t>(context, storage, slots, types, filters, limit_count, desc, start, count);
		break;
	case PhysicalType::INT16:
		cutoff = ReadCutoff<int16_t>(context, storage, slots, types, filters, limit_count, desc, start, count);
		break;
	case PhysicalType::INT32:
		cutoff = ReadCutoff<int32_t>(context, storage, slots, types, filters, limit_count, desc, start, count);
		break;
	case PhysicalType::INT64:
		cutoff = ReadCutoff<int64_t>(context, storage, slots, types, filters, limit_count, desc, start, count);
		break;
	default:
		return;
	}
	if (cutoff.IsNull()) {
		return;
	}
	auto cmp = desc ? ExpressionType::COMPARE_GREATERTHANOREQUALTO : ExpressionType::COMPARE_LESSTHANOREQUALTO;
	if (source.use_scan_bound) {
		// The scan belongs exclusively to this consumer. Keep the proven
		// cutoff as a scan optimization without shrinking DuckDB's estimate
		// for the intermediate it may choose to build a hash table on.
		float threshold;
		idx_t vectors;
		GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::MIN_MAX, threshold, vectors);
		auto filter = ExpressionFilter::CreateComparisonFilter(cmp, std::move(cutoff));
		filter->expr = CreateSelectivityOptionalFilterExpression(std::move(filter->expr), type, threshold, vectors);
		get.table_filters.PushFilter(source.key.column_index, std::move(filter));
		return;
	}
	auto pred = BoundComparisonExpression::Create(cmp, order.expression->Copy(),
	                                              make_uniq<BoundConstantExpression>(std::move(cutoff)));
	auto filter = make_uniq<LogicalFilter>(std::move(pred));
	filter->children.push_back(std::move(input));
	input = std::move(filter);
}

// Rank one contributes at least one row for each nonempty partition. When
// the partition is a stored PK, its ordering payload is constant across all
// rows of that partition. Filtering whole partitions therefore preserves
// every candidate for the outer top N.
static RankedColumn FindRepresentative(ClientContext &context, LogicalOperator &op, ColumnBinding ordering,
                                       const OrderCTEs &ctes, const CTEUses &uses) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		vector<ColumnBinding> columns {ordering};
		auto *input = FollowOrderBindings(op, columns, ctes, &uses);
		return input ? FindRepresentative(context, *input, columns.front(), ctes, uses) : RankedColumn {};
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto type = op.Cast<LogicalComparisonJoin>().join_type;
		if (type != JoinType::LEFT && type != JoinType::RIGHT) {
			return {};
		}
		return FindRepresentative(context, *op.children[type == JoinType::LEFT ? 0 : 1], ordering, ctes, uses);
	}
	case LogicalOperatorType::LOGICAL_FILTER:
		break;
	default:
		return {};
	}
	if (op.expressions.size() != 1 || op.expressions[0]->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
		return {};
	}
	auto &cmp = op.expressions[0]->Cast<BoundFunctionExpression>();
	auto *rank = OrderColumn(BoundComparisonExpression::Left(cmp));
	auto &rhs = BoundComparisonExpression::Right(cmp);
	if (!rank || !IsLiteral(rhs) || rhs.GetReturnType() != LogicalType::BIGINT || rhs.IsVolatile()) {
		return {};
	}
	Value pos;
	if (!ExpressionExecutor::TryEvaluateScalar(context, rhs, pos) || pos.IsNull() || pos.GetValue<int64_t>() != 1) {
		return {};
	}
	auto result = TraceRank(*op.children[0], {rank->Binding(), ordering}, ctes, &uses, true);
	if (!result.window || result.window->expressions.size() != 1) {
		return {};
	}
	auto &window = result.window->expressions[0]->Cast<BoundWindowExpression>();
	if (!IsBuiltinRank(window, {"row_number", "rank", "dense_rank"}) || window.Partitions().size() != 1) {
		return {};
	}
	auto *key = OrderColumn(*window.Partitions()[0]);
	if (!key) {
		return {};
	}
	auto &input = *result.window->children[0];
	auto part = FindGroupedOrderSource(context, input, key->Binding(), ctes);
	auto order = FindGroupedOrderSource(context, input, result.order_key, ctes);
	if (!part.scan || part.scan != order.scan || !TableOperatorManager::IsPrimaryKeyColumn(*part.scan, part.key)) {
		return {};
	}
	return result;
}

static void BoundGroupedLimit(ClientContext &context, LogicalLimit &limit, const OrderCTEs &ctes, const CTEUses &uses) {
	if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE || limit.offset_val.Type() != LimitNodeType::UNSET ||
	    limit.children[0]->type != LogicalOperatorType::LOGICAL_ORDER_BY) {
		return;
	}
	auto limit_count = limit.limit_val.GetConstantValue();
	auto &sort = limit.children[0]->Cast<LogicalOrder>();
	if (!limit_count || limit_count > STANDARD_VECTOR_SIZE || sort.orders.empty()) {
		return;
	}
	auto &order = sort.orders.front();
	auto *col = OrderColumn(*order.expression);
	if (col && !sort.children[0]->HasSideEffects()) {
		auto result = FindRepresentative(context, *sort.children[0], col->Binding(), ctes, uses);
		if (result.window) {
			BoundOrderByNode inner(order.type, order.null_order,
			                       make_uniq<BoundColumnRefExpression>(col->GetReturnType(), result.order_key));
			AddWitnessBound(context, result.window->children[0], inner, limit_count, ctes, uses);
			return;
		}
	}
	AddWitnessBound(context, sort.children[0], order, limit_count, ctes, uses);
}

static void BoundFilteredRank(ClientContext &context, LogicalFilter &filter, const OrderCTEs &ctes,
                              const CTEUses &uses) {
	for (auto &predicate : filter.expressions) {
		if (predicate->GetExpressionType() != ExpressionType::COMPARE_LESSTHANOREQUALTO) {
			continue;
		}
		auto &cmp = predicate->Cast<BoundFunctionExpression>();
		auto *key = OrderColumn(BoundComparisonExpression::Left(cmp));
		auto *rhs = &BoundComparisonExpression::Right(cmp);
		if (!key || rhs->GetReturnType() != LogicalType::BIGINT) {
			continue;
		}
		if (!IsLiteral(*rhs)) {
			continue;
		}
		Value v;
		if (!rhs->IsFoldable() || rhs->IsVolatile() || !ExpressionExecutor::TryEvaluateScalar(context, *rhs, v) ||
		    v.IsNull()) {
			continue;
		}
		auto limit_count = v.GetValue<int64_t>();
		if (limit_count < 1 || limit_count > STANDARD_VECTOR_SIZE) {
			continue;
		}
		auto found = TraceRank(*filter.children[0], {key->Binding()}, ctes, &uses);
		auto *window = found.window;
		if (!window || window->expressions.size() != 1) {
			continue;
		}
		auto &expr = window->expressions[0]->Cast<BoundWindowExpression>();
		if (!IsBuiltinRank(expr, {"row_number", "rank"}) || !expr.Partitions().empty() || expr.OrderBy().empty()) {
			continue;
		}
		AddWitnessBound(context, window->children[0], expr.OrderBy()[0], idx_t(limit_count), ctes, uses);
	}
}

static void RemoveRedundantRankOrder(LogicalOrder &op, const OrderCTEs &ctes) {
	auto &orders = op.orders;
	for (idx_t i = orders.size(); i > 1; --i) {
		auto &first = orders[i - 2];
		auto &second = orders[i - 1];
		auto *rank = OrderColumn(*first.expression);
		auto *key = OrderColumn(*second.expression);
		if (first.type == OrderType::ASCENDING && rank && key &&
		    SameRankOrder(*op.children[0], rank->Binding(), key->Binding(), second, ctes)) {
			orders.erase(orders.begin() + static_cast<ptrdiff_t>(i - 2));
		}
	}
}

static void GatherOrderRules(LogicalOperator &op, OrderCTEs &ctes, CTEUses &uses,
                             vector<LogicalOperator *> &candidates) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		ctes.emplace(op.Cast<LogicalMaterializedCTE>().table_index.index, op.children[0].get());
	} else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		++uses[op.Cast<LogicalCTERef>().cte_index.index];
	}
	for (auto &child : op.children) {
		GatherOrderRules(*child, ctes, uses, candidates);
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		candidates.push_back(&op);
		break;
	default:
		break;
	}
}

// A nonempty rank partition contains rank 1. Following only row-preserving
// operators ensures at least one row remains after this predicate.
static bool RetainsFirstRank(ClientContext &context, const OrderCTEs &ctes, LogicalOperator &input,
                             Expression &predicate) {
	if (predicate.GetExpressionType() != ExpressionType::COMPARE_LESSTHANOREQUALTO) {
		return false;
	}
	auto &cmp = predicate.Cast<BoundFunctionExpression>();
	auto *key = OrderColumn(BoundComparisonExpression::Left(cmp));
	auto &rhs = BoundComparisonExpression::Right(cmp);
	Value limit;
	if (!key || rhs.GetReturnType() != LogicalType::BIGINT || !IsLiteral(rhs) || !rhs.IsFoldable() ||
	    !ExpressionExecutor::TryEvaluateScalar(context, rhs, limit) || limit.IsNull() ||
	    limit.GetValue<int64_t>() < 1) {
		return false;
	}
	auto ranked = TraceRank(input, {key->Binding()}, ctes, nullptr, true);
	if (!ranked.window) {
		return false;
	}
	auto &win = ranked.window->expressions[ranked.index]->Cast<BoundWindowExpression>();
	return IsBuiltinRank(win, {"row_number", "rank", "dense_rank"});
}

// Decorrelation shares the MARK join's outer input. Place a simple predicate
// on its independent product input before that shared relation is built.
static void RestrictListInput(ClientContext &context, const OrderCTEs &ctes, LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
		return;
	}
	auto *dep = op.children[0].get();
	while (dep->type == LogicalOperatorType::LOGICAL_FILTER) {
		for (auto &expr : dep->expressions) {
			if (expr->IsVolatile() || expr->CanThrow()) {
				return;
			}
		}
		dep = dep->children[0].get();
	}
	if (dep->type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN ||
	    dep->Cast<LogicalDependentJoin>().join_type != JoinType::MARK || !dep->Cast<LogicalDependentJoin>().any_join ||
	    dep->children[0]->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return;
	}
	auto &rhs = *dep->children[1];
	if (rhs.type != LogicalOperatorType::LOGICAL_PROJECTION || rhs.expressions.size() != 1 ||
	    rhs.expressions[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    rhs.children[0]->type != LogicalOperatorType::LOGICAL_UNNEST) {
		return;
	}
	auto &unnest = *rhs.children[0];
	if (unnest.children[0]->type != LogicalOperatorType::LOGICAL_DUMMY_SCAN || unnest.expressions.size() != 1 ||
	    unnest.expressions[0]->GetExpressionClass() != ExpressionClass::BOUND_UNNEST) {
		return;
	}
	auto &list = *unnest.expressions[0]->Cast<BoundUnnestExpression>().Child();
	auto &mark = dep->Cast<LogicalDependentJoin>();
	if (list.IsVolatile() || list.HasSubquery() || list.HasParameter() ||
	    (mark.condition && (mark.condition->CanThrow() || mark.condition->IsVolatile()))) {
		return;
	}
	for (auto &expr : op.expressions) {
		if (!BoundComparisonExpression::IsComparison(*expr) || expr->IsVolatile() || expr->CanThrow()) {
			continue;
		}
		auto &cmp = expr->Cast<BoundFunctionExpression>();
		auto &lhs = BoundComparisonExpression::Left(cmp);
		auto &rhs_key = BoundComparisonExpression::Right(cmp);
		if (lhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    lhs.Cast<BoundColumnRefExpression>().Depth() || !rhs_key.IsFoldable() || rhs_key.IsVolatile() ||
		    rhs_key.CanThrow()) {
			continue;
		}
		for (auto &input : dep->children[0]->children) {
			auto bindings = input->GetColumnBindings();
			if (std::find(bindings.begin(), bindings.end(), lhs.Cast<BoundColumnRefExpression>().Binding()) !=
			    bindings.end()) {
				if (list.CanThrow()) {
					bool independent = !mark.correlated_columns.empty();
					for (auto &col : mark.correlated_columns) {
						independent &= std::find(bindings.begin(), bindings.end(), col.binding) == bindings.end();
					}
					if (!independent || !RetainsFirstRank(context, ctes, *input, *expr)) {
						continue;
					}
				}
				auto filter = make_uniq<LogicalFilter>(expr->Copy());
				filter->children.push_back(std::move(input));
				input = std::move(filter);
				break;
			}
		}
	}
}

} // namespace

void RestrictListMembershipInputs(ClientContext &context, LogicalOperator &plan) {
	OrderCTEs ctes;
	CTEUses uses;
	vector<LogicalOperator *> candidates;
	GatherOrderRules(plan, ctes, uses, candidates);
	for (auto *op : candidates) {
		RestrictListInput(context, ctes, *op);
	}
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
		if ((join.join_type != JoinType::LEFT && join.join_type != JoinType::RIGHT) || !join.condition ||
		    join.condition->IsVolatile() || join.condition->CanThrow() || join.condition->HasSubquery() ||
		    join.HasProjectionMap()) {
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
		product = FollowOrderBindings(*product, keys, {}, nullptr);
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
		orders[on_left ? 0 : 1].emplace_back(
		    order.type, order.null_order,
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

void OptimizeGroupedOrder(ClientContext &context, LogicalOperator &plan) {
	bool simplify = !Optimizer::OptimizerDisabled(context, OptimizerType::REDUNDANT_ORDER_KEYS);
	bool bound = !Optimizer::OptimizerDisabled(context, OptimizerType::TOP_N) &&
	             !Optimizer::OptimizerDisabled(context, OptimizerType::FILTER_PUSHDOWN);
	if (!simplify && !bound) {
		return;
	}
	OrderCTEs ctes;
	CTEUses uses;
	vector<LogicalOperator *> candidates;
	GatherOrderRules(plan, ctes, uses, candidates);
	for (auto *op : candidates) {
		if (simplify && op->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
			RemoveRedundantRankOrder(op->Cast<LogicalOrder>(), ctes);
		} else if (bound && op->type == LogicalOperatorType::LOGICAL_LIMIT) {
			BoundGroupedLimit(context, op->Cast<LogicalLimit>(), ctes, uses);
		} else if (bound && op->type == LogicalOperatorType::LOGICAL_FILTER) {
			BoundFilteredRank(context, op->Cast<LogicalFilter>(), ctes, uses);
		}
	}
}

} // namespace duckdb
