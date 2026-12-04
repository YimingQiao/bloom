#include "duckdb/main/attached_database.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "predicate_transfer/transfer_plan/base_graph_manager.hpp"

#include <algorithm>
#include "predicate_transfer/join_graph/filter_target.hpp"
#include "predicate_transfer/join_graph/key_column.hpp"

#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"

#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"

#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include <queue>

namespace duckdb {

//===--------------------------------------------------------------------===//
// JoinKeyTableGroup
//===--------------------------------------------------------------------===//

void JoinKeyTableGroup::Union(const JoinKeyTableGroup &other) {
	table_ids.insert(other.table_ids.begin(), other.table_ids.end());
}

string JoinKeyTableGroup::ToString() const {
	stringstream ss;
	ss << "(ids=[";
	for (auto &id : table_ids) {
		ss << "(" << id.first << ", " << id.second.ToString() << "), ";
	}
	ss << "])";
	return ss.str();
}

//===--------------------------------------------------------------------===//
// EdgeInfo
//===--------------------------------------------------------------------===//

string EdgeInfo::ToString() const {
	stringstream ss;
	ss << "(left_table=";
	ss << TableOperatorManager::GetScalarTableIndex(left_table);
	ss << ", right_table=";
	ss << TableOperatorManager::GetScalarTableIndex(right_table);
	ss << ", keys=[";
	for (idx_t i = 0; i < left_bindings.size(); ++i) {
		if (i > 0) {
			ss << ", ";
		}
		ss << left_bindings[i].ToString() << "=" << right_bindings[i].ToString() << ":" << return_types[i].ToString();
	}
	ss << "]";
	ss << ", protect_left=" << protect_left;
	ss << ", protect_right=" << protect_right;
	ss << ")";
	return ss.str();
}

//===--------------------------------------------------------------------===//
// BaseGraphManager — Union-Find helpers
//===--------------------------------------------------------------------===//

using BindingParentMap = unordered_map<ColumnBinding, ColumnBinding, ColumnBindingHashFunc>;

static ColumnBinding FindBindingRoot(const ColumnBinding &binding, BindingParentMap &parents) {
	auto it = parents.find(binding);
	if (it == parents.end()) {
		return binding;
	}
	ColumnBinding root = it->second;
	if (root != binding) {
		root = FindBindingRoot(root, parents);
		parents[binding] = root; // Path compression
	}
	return root;
}

static void UnionBindings(const ColumnBinding &a, const ColumnBinding &b, const LogicalType &type,
                          BindingParentMap &parents, BindingGroupMap &group_map) {
	ColumnBinding root_a = FindBindingRoot(a, parents);
	ColumnBinding root_b = FindBindingRoot(b, parents);
	if (root_a == root_b) {
		return;
	}

	// Union by attaching b to a
	parents[root_b] = root_a;

	auto &group_a = group_map[root_a];
	if (!group_a) {
		group_a = make_shared_ptr<JoinKeyTableGroup>(a.table_index.index, a, type);
	}

	auto &group_b = group_map[root_b];
	if (!group_b) {
		group_b = make_shared_ptr<JoinKeyTableGroup>(b.table_index.index, b, type);
	}

	group_a->Union(*group_b);
	group_map[root_a] = group_a;
}

//===--------------------------------------------------------------------===//
// BaseGraphManager — AddEdgePair
//===--------------------------------------------------------------------===//

void BaseGraphManager::AddEdgePair(LogicalOperator &left_node, vector<ColumnBinding> left_bindings,
                                   LogicalOperator &right_node, vector<ColumnBinding> right_bindings,
                                   vector<LogicalType> forward_types, bool protect_left, bool protect_right) {
	idx_t left_id = TableOperatorManager::GetScalarTableIndex(left_node);
	idx_t right_id = TableOperatorManager::GetScalarTableIndex(right_node);

	EdgeInfo edge(std::move(forward_types), left_node, std::move(left_bindings), right_node, std::move(right_bindings));
	edge.protect_left = protect_left;
	edge.protect_right = protect_right;

	// The flipped twin keeps the same return_types as the forward edge.
	// Both sides of an equality join share the same logical type, and the
	// authoritative type comes from the JoinKeyTableGroup (or the original
	// join condition).  Do NOT re-resolve via right_node.types[col] — post-
	// rename column_index is not guaranteed to index into the operator's
	// output `types` once a compression projection has shrunk it.
	EdgeInfo flipped = edge.Flip();

	neighbor_matrix[left_id][right_id].push_back(std::move(edge));
	neighbor_matrix[right_id][left_id].push_back(std::move(flipped));
}

//===--------------------------------------------------------------------===//
// BaseGraphManager — Build
//===--------------------------------------------------------------------===//

bool BaseGraphManager::Build(LogicalOperator &plan, const char *&skip_reason, bool require_union_transfer) {
	skip_reason = "no_transfer_graph";
	// 1. Discover all table operators and join operators in the plan.
	if (auto reason = table_operator_manager.Build(plan)) {
		skip_reason = reason;
	}
	if (table_operator_manager.GetAllTableOperators().size() < 2) {
		return false;
	}
	// 2. Translate joins into edges, then close under join-key equivalence.
	auto &joins = table_operator_manager.GetAllJoinOperators();
	bool has_union_transfer = ExtractEdgesInfo(joins);
	if (require_union_transfer && !has_union_transfer) {
		skip_reason = "independent_set_branches";
		return false;
	}
	DiscoverEdges();
	// OR arms cannot seed equality closure or be bundled as a composite key.
	for (auto &entry : joins) {
		if (entry.get().type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
			AddDisjunctiveEdges(entry.get());
		}
	}
	return !neighbor_matrix.empty();
}

//===--------------------------------------------------------------------===//
// BaseGraphManager — ExtractEdgesInfo helpers
//===--------------------------------------------------------------------===//

// Orientation-insensitive fingerprint of a join edge. All key_cols entries
// share the same (lo_table, hi_table), so only column_index values vary.
struct EdgeKey {
	idx_t lo_table;
	idx_t hi_table;
	vector<pair<idx_t, idx_t>> key_cols; // (lo_side_col, hi_side_col) per join key

	bool operator==(const EdgeKey &other) const {
		return lo_table == other.lo_table && hi_table == other.hi_table && key_cols == other.key_cols;
	}

	struct Hash {
		size_t operator()(const EdgeKey &k) const {
			size_t h = std::hash<idx_t> {}(k.lo_table) ^ (std::hash<idx_t> {}(k.hi_table) << 1U);
			for (auto &p : k.key_cols) {
				h ^= (std::hash<idx_t> {}(p.first) << 1U) + std::hash<idx_t> {}(p.second);
			}
			return h;
		}
	};
};

// Build an orientation-insensitive fingerprint for one (left_table, right_table)
// group of key columns. Sorted so differently-ordered conditions collapse.
static EdgeKey MakeEdgeKey(idx_t left_table, idx_t right_table, const vector<ColumnBinding> &left_bindings,
                           const vector<ColumnBinding> &right_bindings) {
	EdgeKey key;
	const bool forward = left_table <= right_table;
	key.lo_table = forward ? left_table : right_table;
	key.hi_table = forward ? right_table : left_table;
	for (idx_t i = 0; i < left_bindings.size(); ++i) {
		idx_t lo_col = (forward ? left_bindings[i] : right_bindings[i]).column_index;
		idx_t hi_col = (forward ? right_bindings[i] : left_bindings[i]).column_index;
		key.key_cols.emplace_back(lo_col, hi_col);
	}
	std::sort(key.key_cols.begin(), key.key_cols.end());
	return key;
}

// Decide whether this join participates in PT, and which side (if any) must
// be protected from filter injection. Returns false if the join type is not
// safe to use for predicate transfer.
static bool ComputeJoinProtection(const LogicalComparisonJoin &join, bool &protect_left, bool &protect_right) {
	protect_left = false;
	protect_right = false;
	switch (join.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		switch (join.join_type) {
		case JoinType::LEFT:
			protect_left = true;
			return true;
		case JoinType::RIGHT:
		case JoinType::MARK:
			protect_right = true;
			return true;
		case JoinType::INNER:
		case JoinType::SEMI:
		case JoinType::RIGHT_SEMI:
			return true;
		default:
			return false;
		}
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		if (join.delim_flipped == 0) {
			protect_left = true;
		} else {
			protect_right = true;
		}
		return true;
	default:
		return false;
	}
}

// Default to the join condition's own type. If rename resolved to a
// different binding AND the scan's output type for that column differs
// (a compression projection inserted a type cast, e.g. BIGINT → UINTEGER),
// use the scan's type because the BF operates on the uncompressed column.
static LogicalType ResolveSourceKeyType(const ColumnBinding &pre_rename, const ColumnBinding &post_rename,
                                        LogicalOperator &node, const LogicalType &fallback) {
	if (pre_rename == post_rename) {
		return fallback;
	}

	// A binding's column index is stable across projection pruning and may
	// not equal its position in the operator's output types.
	const auto bindings = node.GetColumnBindings();
	const auto it = std::find(bindings.begin(), bindings.end(), post_rename);
	if (it != bindings.end()) {
		const auto output_index = static_cast<idx_t>(it - bindings.begin());
		if (output_index < node.types.size()) {
			return node.types[output_index];
		}
	}
	return fallback;
}

// Only a value-preserving binding can be hashed on behalf of the outer join.
// Intermediate window inputs may supply a superset, never receive on that edge.
static bool IsHashEndpoint(const predicate_transfer_graph::FilterTarget &target, const LogicalType &type) {
	auto bindings = target.input.GetColumnBindings();
	auto it = std::find(bindings.begin(), bindings.end(), target.binding);
	if (it == bindings.end()) {
		return false;
	}
	if (target.input.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = target.input.Cast<LogicalGet>();
		auto col = target.binding.column_index;
		if (target.binding.table_index != get.table_index || col.GetIndex() >= get.GetColumnIds().size() ||
		    get.GetColumnType(get.GetColumnIds()[col]) != type) {
			return false;
		}
	} else if (target.input.types.size() != bindings.size() || target.input.types[it - bindings.begin()] != type) {
		return false;
	}
	auto value = target.Value(type);
	return value && value->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
}

// A UNION branch cannot represent the key domain of the whole input.
static bool IsSingleScanKey(const vector<predicate_transfer_graph::FilterTarget> &targets, const LogicalType &type,
                            bool allow_materialized = false) {
	if (targets.size() != 1 || targets.front().through_union) {
		return false;
	}
	const auto scan = targets.front().input.type;
	return (scan == LogicalOperatorType::LOGICAL_GET ||
	        (allow_materialized && scan == LogicalOperatorType::LOGICAL_CHUNK_GET)) &&
	       IsHashEndpoint(targets.front(), type);
}

// A traced column belongs to the registered vertex only if peeling its scan
// filters reaches the same input. A matching table index alone is insufficient.
static LogicalOperator *FindFilterVertex(TableOperatorManager &tables,
                                         const predicate_transfer_graph::FilterTarget &target) {
	auto *vertex = tables.GetTableOperator(target.binding.table_index.index);
	auto *leaf = vertex;
	while (leaf && leaf->type == LogicalOperatorType::LOGICAL_FILTER) {
		leaf = leaf->children.front().get();
	}
	return leaf == &target.input ? vertex : nullptr;
}

// An equality conjunct is necessary for its entire OR arm. Residual terms
// stay in the join and are evaluated there with their original semantics.
static const Expression *FindJoinEquality(const Expression &expr, const vector<ColumnBinding> &left,
                                          const vector<ColumnBinding> &right) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			if (auto equality = FindJoinEquality(*child, left, right)) {
				return equality;
			}
		}
		return nullptr;
	}
	if (expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
		return nullptr;
	}
	auto &eq = expr.Cast<BoundFunctionExpression>();
	auto &a = BoundComparisonExpression::Left(eq), &b = BoundComparisonExpression::Right(eq);
	if (a.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    b.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF || !a.GetReturnType().IsIntegral() ||
	    a.GetReturnType() != b.GetReturnType()) {
		return nullptr;
	}
	auto &x = a.Cast<BoundColumnRefExpression>(), &y = b.Cast<BoundColumnRefExpression>();
	auto in = [](const vector<ColumnBinding> &cols, ColumnBinding col) {
		return std::find(cols.begin(), cols.end(), col) != cols.end();
	};
	return !x.Depth() && !y.Depth() &&
	               ((in(left, x.Binding()) && in(right, y.Binding())) ||
	                (in(left, y.Binding()) && in(right, x.Binding())))
	           ? &expr
	           : nullptr;
}

void BaseGraphManager::AddDisjunctiveEdges(LogicalOperator &op) {
	auto &join = op.Cast<LogicalAnyJoin>();
	auto &arms = join.condition->Cast<BoundConjunctionExpression>().GetChildren();
	for (idx_t side = 0; side < 2; ++side) {
		if ((side == 0 && join.join_type == JoinType::RIGHT) || (side == 1 && join.join_type == JoinType::LEFT)) {
			continue;
		}
		auto &source = *op.children[side];
		auto &dest = *op.children[1 - side];
		auto source_cols = source.GetColumnBindings();
		auto dest_cols = dest.GetColumnBindings();
		vector<ColumnBinding> builds, probes;
		vector<LogicalType> types;
		LogicalOperator *sender = nullptr, *receiver = nullptr;
		for (auto &arm : arms) {
			auto *equality = FindJoinEquality(*arm, source_cols, dest_cols);
			if (!equality) {
				break;
			}
			auto &eq = equality->Cast<BoundFunctionExpression>();
			auto &a = BoundComparisonExpression::Left(eq), &b = BoundComparisonExpression::Right(eq);
			auto &left = a.Cast<BoundColumnRefExpression>(), &right = b.Cast<BoundColumnRefExpression>();
			auto from = left.Binding(), to = right.Binding();
			if (std::find(source_cols.begin(), source_cols.end(), from) == source_cols.end()) {
				std::swap(from, to);
			}
			auto donors = predicate_transfer_graph::FindDomainSources(source, from, true);
			auto targets = predicate_transfer_graph::FindPredicateTargets(dest, to);
			auto type = a.GetReturnType();
			if (!IsSingleScanKey(donors, type) || !IsSingleScanKey(targets, type)) {
				break;
			}
			auto *src = FindFilterVertex(table_operator_manager, donors.front());
			auto *dst = FindFilterVertex(table_operator_manager, targets.front());
			if (!src || !dst || src == dst || (sender && (sender != src || receiver != dst))) {
				break;
			}
			sender = src;
			receiver = dst;
			builds.push_back(donors[0].binding);
			probes.push_back(targets[0].binding);
			types.push_back(type);
		}
		if (builds.size() != arms.size() || builds.size() < 2) {
			continue;
		}
		auto from = builds.front().table_index.index, to = probes.front().table_index.index;
		EdgeInfo edge(std::move(types), *sender, std::move(builds), *receiver, std::move(probes));
		edge.disjunctive = true;
		edge.protect_left = true;
		neighbor_matrix[from][to].push_back(edge);
		neighbor_matrix[to][from].push_back(edge.Flip());
	}
}

// A row-ID ranking already benefits from DuckDB's native payload lookup.
// Read an extra key from its candidates only to prune a join below the receiver.
static bool ContainsJoin(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
		return true;
	}
	return std::any_of(op.children.begin(), op.children.end(), [](const auto &child) { return ContainsJoin(*child); });
}

static bool MatchedNonNullKey(LogicalOperator &op, LogicalGet &scan, ColumnBinding key, const LogicalType &type) {
	if (op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		return MatchedNonNullKey(*op.children[0], scan, key, type);
	}
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return false;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::INNER) {
		return false;
	}
	for (auto &cond : join.conditions) {
		if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		for (idx_t side = 0; side < 2; ++side) {
			auto &expr = side ? cond.GetRHS() : cond.GetLHS();
			if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				continue;
			}
			auto traced = predicate_transfer_graph::FindPredicateTargets(
			    *op.children[side], expr.Cast<BoundColumnRefExpression>().Binding());
			if (traced.size() == 1 && &traced[0].input == &scan && traced[0].binding == key &&
			    !traced[0].through_union && IsHashEndpoint(traced[0], type)) {
				return true;
			}
		}
	}
	return MatchedNonNullKey(*op.children[0], scan, key, type) || MatchedNonNullKey(*op.children[1], scan, key, type);
}

// For a self-join on the stored primary key, both aliases identify the same
// tuple. A winning tuple may receive a filter on its group (never on an
// arbitrary candidate within the group).
void BaseGraphManager::AddRankPartitionEdge(LogicalOperator &source_input, const BoundColumnRefExpression &source_key,
                                            LogicalOperator &target_input, const BoundColumnRefExpression &target_key) {
	auto *group = &target_input;
	while (group->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	       group->type == LogicalOperatorType::LOGICAL_FILTER) {
		group = group->children[0].get();
	}
	if (group->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}

	auto &agg = group->Cast<LogicalAggregate>();
	if (agg.groups.size() != 1 || agg.grouping_sets.size() > 1 || !agg.grouping_functions.empty()) {
		return;
	}
	auto winner = predicate_transfer_graph::FindDomainSources(target_input, target_key.Binding());
	if (!IsSingleScanKey(winner, target_key.GetReturnType())) {
		return;
	}
	auto &receiver = winner[0].input.Cast<LogicalGet>();
	if (!TableOperatorManager::IsPrimaryKeyColumn(receiver, winner[0].binding) || receiver.at_clause) {
		return;
	}
	auto donors = predicate_transfer_graph::FindDomainSources(source_input, source_key.Binding());
	if (!IsSingleScanKey(donors, source_key.GetReturnType())) {
		return;
	}
	auto &donor = donors[0].input.Cast<LogicalGet>();
	if (!receiver.GetTable()->GetStorage().GetAttached().IsReadOnly() || &donor == &receiver || donor.at_clause ||
	    donor.GetTable() != receiver.GetTable() ||
	    !TableOperatorManager::IsPrimaryKeyColumn(donor, donors[0].binding)) {
		return;
	}
	auto partitions =
	    predicate_transfer_graph::FindPredicateTargets(agg, ColumnBinding(agg.group_index, ProjectionIndex(0)));
	if (partitions.size() != 1 || partitions[0].through_union || &partitions[0].input != &receiver) {
		return;
	}
	auto &partition = partitions[0];
	if (partition.binding == winner[0].binding) {
		return;
	}
	auto column = receiver.GetColumnIndex(partition.binding);
	if (column.IsVirtualColumn() || column.HasChildren() || column.HasType()) {
		return;
	}
	auto type = receiver.GetColumnType(column);
	if (!type.IsIntegral() || !IsHashEndpoint(partition, type)) {
		return;
	}
	auto slot = donor.TryGetProjectionIndex(column.GetPrimaryIndex());
	if (!slot.IsValid() || donor.GetColumnIndex(slot) != column) {
		return;
	}
	ColumnBinding binding(donor.table_index, slot);
	auto outputs = donor.GetColumnBindings();
	if (std::find(outputs.begin(), outputs.end(), binding) == outputs.end()) {
		return;
	}
	// A normal Bloom probe rejects NULL. The PK equality alone does not
	// exclude two equal rows whose partition key is NULL.
	auto filter = donor.table_filters.TryGetFilterByColumnIndex(slot);
	bool excludes_null = false;
	if (filter && filter->filter_type == TableFilterType::EXPRESSION_FILTER) {
		auto &expr = *filter->Cast<ExpressionFilter>().expr;
		excludes_null =
		    expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL &&
		    ExpressionFilter::IsSimpleFilterColumnRef(*expr.Cast<BoundOperatorExpression>().GetChildren().front());
	}
	if (!excludes_null && !MatchedNonNullKey(source_input, donor, binding, type)) {
		return;
	}
	auto *source = table_operator_manager.GetTableOperator(binding.table_index.index);
	auto *target = table_operator_manager.GetTableOperator(partition.binding.table_index.index);

	if (source == &donor && target == &receiver) {
		auto &edges = neighbor_matrix[donor.table_index.index][receiver.table_index.index];
		if (std::any_of(edges.begin(), edges.end(), [&](const EdgeInfo &edge) {
			    return !edge.protect_right && edge.left_bindings.size() == 1 && edge.left_bindings[0] == binding &&
			           edge.right_bindings[0] == partition.binding;
		    })) {
			return;
		}
		AddEdgePair(*source, {binding}, *target, {partition.binding}, {type}, true, false);
	}
}

static bool ResolveCTEDonor(TableOperatorManager &tables, vector<predicate_transfer_graph::FilterTarget> &donors,
                            const LogicalType &type) {
	bool crossed_cte = false;
	while (donors.size() == 1 && !donors[0].through_union &&
	       donors[0].input.type == LogicalOperatorType::LOGICAL_CTE_REF && IsHashEndpoint(donors[0], type)) {
		auto *cte = tables.GetCTE(donors[0].input.Cast<LogicalCTERef>().cte_index);
		auto slot = donors[0].binding.column_index.GetIndex();
		if (!cte) {
			break;
		}
		auto outputs = cte->children[0]->GetColumnBindings();
		if (slot >= outputs.size()) {
			break;
		}
		crossed_cte = true;
		donors = predicate_transfer_graph::FindDomainSources(*cte->children[0], outputs[slot]);
	}
	return crossed_cte;
}

void BaseGraphManager::AddCTEReceiverEdges(LogicalComparisonJoin &join) {
	if (join.join_type != JoinType::INNER && join.join_type != JoinType::LEFT && join.join_type != JoinType::RIGHT &&
	    join.join_type != JoinType::SEMI && join.join_type != JoinType::RIGHT_SEMI) {
		return;
	}
	for (auto &cond : join.conditions) {
		if (!predicate_transfer_graph::IsColumnEquality(cond)) {
			continue;
		}
		for (idx_t side = 0; side < 2; ++side) {
			// Only the preserved side can send across an outer join.
			if ((join.join_type == JoinType::LEFT && side == 1) || (join.join_type == JoinType::RIGHT && side == 0)) {
				continue;
			}
			auto &from = (side ? cond.GetRHS() : cond.GetLHS()).Cast<BoundColumnRefExpression>();
			auto &to = (side ? cond.GetLHS() : cond.GetRHS()).Cast<BoundColumnRefExpression>();
			auto donors = predicate_transfer_graph::FindDomainSources(*join.children[side], from.Binding(),
			                                                          ContainsJoin(*join.children[1 - side]));
			// A reference exposes a superset of the consumer keys from its definition.
			// Follow only identity-valued keys and keep every edge out of that source one-way.
			bool crossed_cte = ResolveCTEDonor(table_operator_manager, donors, from.GetReturnType());
			if (!IsSingleScanKey(donors, from.GetReturnType(), true)) {
				continue;
			}
			const bool materialized = donors.front().input.type == LogicalOperatorType::LOGICAL_CHUNK_GET;
			auto *source = FindFilterVertex(table_operator_manager, donors.front());
			if (!source) {
				continue;
			}
			for (auto &ref : predicate_transfer_graph::FindCTEFilterTargets(*join.children[1 - side], to.Binding())) {
				if ((ref.input.type != LogicalOperatorType::LOGICAL_CTE_REF &&
				     !((crossed_cte || materialized) && ref.input.type == LogicalOperatorType::LOGICAL_GET)) ||
				    !IsHashEndpoint(ref, from.GetReturnType())) {
					continue;
				}
				auto *receiver = FindFilterVertex(table_operator_manager, ref);
				if (!receiver || source == receiver) {
					continue;
				}
				auto &edges = neighbor_matrix[donors[0].binding.table_index.index][ref.binding.table_index.index];
				bool present = std::any_of(edges.begin(), edges.end(), [&](const EdgeInfo &edge) {
					return edge.left_bindings.size() == 1 && edge.left_bindings.front() == donors[0].binding &&
					       edge.right_bindings.front() == ref.binding;
				});
				if (!present) {
					AddEdgePair(*source, {donors[0].binding}, *receiver, {ref.binding}, {from.GetReturnType()}, true,
					            false);
				}
			}
		}
	}
}

// An unresolved output can still be bounded by a single source domain.
// Keep the edge one-way: filtering the input of a ranking could change its winners.
void BaseGraphManager::AddDomainEdge(LogicalOperator &source_input, const BoundColumnRefExpression &source_key,
                                     LogicalOperator &target_input, const BoundColumnRefExpression &target_key,
                                     bool null_safe) {
	auto targets = predicate_transfer_graph::FindPredicateTargets(target_input, target_key.Binding());
	const auto &type = source_key.GetReturnType();
	if (!IsSingleScanKey(targets, type)) {
		return;
	}
	auto &scan = targets.front().input.Cast<LogicalGet>();
	if (null_safe) {
		auto col = targets.front().binding.column_index;
		if (!scan.function.statistics_extended || col.GetIndex() >= scan.GetColumnIds().size()) {
			return;
		}
		TableFunctionGetStatisticsInput in(scan.bind_data.get(), scan.GetColumnIds()[col]);
		auto stats = scan.function.statistics_extended(table_operator_manager.context, in);
		if (!stats || stats->CanHaveNull()) {
			return;
		}
	}
	bool full_group = predicate_transfer_graph::IsGroupedInput(target_input) && !scan.table_filters.FilterCount() &&
	                  !scan.table_filters.HasMultiColumnFilters();
	auto donors = predicate_transfer_graph::FindDomainSources(source_input, source_key.Binding(),
	                                                          full_group || ContainsJoin(target_input));
	ResolveCTEDonor(table_operator_manager, donors, type);
	if (!IsSingleScanKey(donors, type, true)) {
		return;
	}
	auto &donor = donors.front();
	auto &target = targets.front();
	auto *source_op = FindFilterVertex(table_operator_manager, donor);
	auto *target_op = FindFilterVertex(table_operator_manager, target);
	if (source_op && target_op && source_op != target_op) {
		AddEdgePair(*source_op, {donor.binding}, *target_op, {target.binding}, {type}, true, false);
	}
}

// A branch is a subset of the union. It can receive a filter on the union's
// output but cannot send its own keys back as the domain of the whole union.
bool BaseGraphManager::AddUnionEdges(LogicalOperator &source_input, LogicalOperator &source, ColumnBinding source_key,
                                     const BoundColumnRefExpression &source_expr, LogicalOperator &union_input,
                                     ColumnBinding union_key) {
	auto donors = predicate_transfer_graph::FindFilterTargets(source_input, source_expr.Binding());
	if (donors.size() != 1 || donors.front().through_union || donors.front().binding != source_key) {
		return false;
	}
	const auto type = ResolveSourceKeyType(source_expr.Binding(), source_key, source, source_expr.GetReturnType());
	bool added = false;
	for (auto &target : predicate_transfer_graph::FindFilterTargets(union_input, union_key)) {
		auto *vertex = FindFilterVertex(table_operator_manager, target);
		if (!target.through_union || !vertex) {
			continue;
		}
		auto exposed = vertex->GetColumnBindings();
		auto pos = std::find(exposed.begin(), exposed.end(), target.binding);
		if (pos == exposed.end()) {
			continue;
		}
		auto output_index = static_cast<idx_t>(pos - exposed.begin());
		if (output_index < vertex->types.size() && vertex->types[output_index] == type) {
			AddEdgePair(source, {source_key}, *vertex, {target.binding}, {type}, true, false);
			added = true;
		}
	}
	return added;
}

//===--------------------------------------------------------------------===//
// BaseGraphManager — ExtractEdgesInfo
//===--------------------------------------------------------------------===//

// Filtering below a window or row limit can change the rows seen above it.
static bool IsBelowRowBoundary(LogicalOperator &op, LogicalOperator &target, bool below = false) {
	if (&op == &target) {
		return below;
	}
	below |= op.type == LogicalOperatorType::LOGICAL_WINDOW || op.type == LogicalOperatorType::LOGICAL_LIMIT ||
	         op.type == LogicalOperatorType::LOGICAL_TOP_N;
	for (auto &child : op.children) {
		if (IsBelowRowBoundary(*child, target, below)) {
			return true;
		}
	}
	return false;
}

static bool ProtectRowBoundary(LogicalOperator &input, LogicalOperator &node, ColumnBinding output,
                               ColumnBinding resolved, const LogicalType &type) {
	if (!IsBelowRowBoundary(input, node)) {
		return false;
	}
	auto targets = predicate_transfer_graph::FindPredicateTargets(input, output);
	for (const auto &target : targets) {
		if (target.binding == resolved && !target.through_union && IsHashEndpoint(target, type)) {
			return false;
		}
	}
	return true;
}

void BaseGraphManager::AddScalarFilterEdges(LogicalOperator &filter) {
	auto &single = filter.children[0]->Cast<LogicalComparisonJoin>();
	// Removing preserved rows before a non-unique scalar lookup could hide a cardinality error.
	if (single.conditions.size() != 1 || !single.conditions[0].IsComparison() ||
	    single.conditions[0].GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    (single.conditions[0].GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
	     single.conditions[0].GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) ||
	    !TableOperatorManager::IsPrimaryLookup(
	        *single.children[1], single.conditions[0].GetRHS().Cast<BoundColumnRefExpression>().Binding())) {
		return;
	}
	for (auto &expr : filter.expressions) {
		if (expr->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		auto &cmp = expr->Cast<BoundFunctionExpression>();
		auto &lhs = BoundComparisonExpression::Left(cmp);
		auto &rhs = BoundComparisonExpression::Right(cmp);
		if (lhs.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
		    rhs.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			auto &l = lhs.Cast<BoundColumnRefExpression>();
			auto &r = rhs.Cast<BoundColumnRefExpression>();
			if (!l.Depth() && !r.Depth()) {
				AddDomainEdge(*single.children[1], l, *single.children[0], r);
				AddDomainEdge(*single.children[1], r, *single.children[0], l);
			}
		}
	}
}

bool BaseGraphManager::ExtractEdgesInfo(const vector<reference<LogicalOperator>> &join_operators) {
	// Parallel vectors of conditions for one (left_table, right_table) pair.
	struct Conditions {
		vector<ColumnBinding> left_bindings;
		vector<ColumnBinding> right_bindings;
		vector<LogicalType> types;
		bool protect_left = false;
		bool protect_right = false;
	};

	bool has_union_transfer = false;
	unordered_set<EdgeKey, EdgeKey::Hash> existed_edges;
	BindingParentMap binding_parents;
	BindingGroupMap group_map;

	for (auto &join_ref : join_operators) {
		auto &join = join_ref.get();
		if (join.type == LogicalOperatorType::LOGICAL_FILTER) {
			AddScalarFilterEdges(join);
			continue;
		}
		if (join.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
		    join.type != LogicalOperatorType::LOGICAL_DELIM_JOIN) {
			continue;
		}
		auto &comp_join = join.Cast<LogicalComparisonJoin>();
		D_ASSERT(comp_join.expressions.empty());

		if (comp_join.join_type == JoinType::SINGLE && join.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			for (auto &cond : comp_join.conditions) {
				if (!predicate_transfer_graph::IsColumnEquality(cond, true)) {
					continue;
				}
				auto &lhs = cond.GetLHS().Cast<BoundColumnRefExpression>();
				auto &rhs = cond.GetRHS().Cast<BoundColumnRefExpression>();
				if (!lhs.Depth() && !rhs.Depth()) {
					AddDomainEdge(*join.children[0], lhs, *join.children[1], rhs,
					              cond.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM);
				}
			}
			continue;
		}
		bool protect_left, protect_right;
		if (!ComputeJoinProtection(comp_join, protect_left, protect_right)) {
			continue;
		}

		// Group conditions by resolved (left_table, right_table). Nesting handles
		// the rare case of a comparison join whose subtrees each contain multiple
		// base tables and whose conditions target different pairs.
		unordered_map<idx_t, unordered_map<idx_t, Conditions>> by_table_pair;

		for (auto &cond : comp_join.conditions) {
			if (!predicate_transfer_graph::IsColumnEquality(cond, true)) {
				continue;
			}
			auto &left_expr = cond.GetLHS().Cast<BoundColumnRefExpression>();
			auto &right_expr = cond.GetRHS().Cast<BoundColumnRefExpression>();
			if (cond.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
				for (idx_t target = 0; target < 2; ++target) {
					auto &input = *join.children[target];
					const bool optional = comp_join.join_type == (target ? JoinType::LEFT : JoinType::RIGHT);
					if (!optional &&
					    !(comp_join.join_type == JoinType::INNER && predicate_transfer_graph::IsGroupedInput(input))) {
						continue;
					}
					auto &source = target ? left_expr : right_expr;
					auto &key = target ? right_expr : left_expr;
					// A NULL-safe comparison can prune a group only when its stored
					// key cannot be NULL. AddDomainEdge checks the receiver's stats.
					AddDomainEdge(*join.children[1 - target], source, input, key, true);
				}
				continue;
			}
			if (comp_join.join_type == JoinType::INNER) {
				AddRankPartitionEdge(*join.children[0], left_expr, *join.children[1], right_expr);
				AddRankPartitionEdge(*join.children[1], right_expr, *join.children[0], left_expr);
			}
			ColumnBinding left_binding = table_operator_manager.GetRenaming(left_expr.Binding());
			ColumnBinding right_binding = table_operator_manager.GetRenaming(right_expr.Binding());

			auto *left_node = table_operator_manager.GetTableOperator(left_binding.table_index.index);
			auto *right_node = table_operator_manager.GetTableOperator(right_binding.table_index.index);
			if (!left_node || !right_node) {
				const bool outer_or_inner = comp_join.join_type == JoinType::INNER ||
				                            comp_join.join_type == JoinType::LEFT ||
				                            comp_join.join_type == JoinType::RIGHT;
				if (outer_or_inner) {
					if (!protect_right) {
						AddDomainEdge(*join.children[0], left_expr, *join.children[1], right_expr);
					}
					if (!protect_left) {
						AddDomainEdge(*join.children[1], right_expr, *join.children[0], left_expr);
					}
				}
				if (comp_join.join_type == JoinType::INNER && (left_node || right_node)) {
					bool source_left = left_node != nullptr;
					auto &source = source_left ? *left_node : *right_node;
					auto &source_expr = source_left ? left_expr : right_expr;
					auto &target_expr = source_left ? right_expr : left_expr;
					has_union_transfer |= AddUnionEdges(*join.children[source_left ? 0 : 1], source,
					                                    source_left ? left_binding : right_binding, source_expr,
					                                    *join.children[source_left ? 1 : 0], target_expr.Binding());
				}
				continue;
			}

			auto left_key_type =
			    ResolveSourceKeyType(left_expr.Binding(), left_binding, *left_node, cond.GetLHS().GetReturnType());
			auto right_key_type =
			    ResolveSourceKeyType(right_expr.Binding(), right_binding, *right_node, cond.GetRHS().GetReturnType());
			// A per-column table filter hashes the scan column in its storage
			// type. If the two resolved inputs differ (e.g. TINYINT projected
			// as BIGINT and joined to a BIGINT column), one Bloom filter cannot
			// represent both sides without an explicit cast expression. Leave
			// this edge to DuckDB's native cast-aware join filter.
			if (left_key_type != right_key_type) {
				continue;
			}

			auto &bucket = by_table_pair[left_binding.table_index.index][right_binding.table_index.index];
			bucket.left_bindings.push_back(left_binding);
			bucket.right_bindings.push_back(right_binding);
			bucket.types.push_back(left_key_type);

			bucket.protect_left |=
			    table_operator_manager.IsRuntimeCTEInput(right_binding.table_index.index) ||
			    ProtectRowBoundary(*join.children[0], *left_node, left_expr.Binding(), left_binding, left_key_type);
			bucket.protect_right |=
			    table_operator_manager.IsRuntimeCTEInput(left_binding.table_index.index) ||
			    ProtectRowBoundary(*join.children[1], *right_node, right_expr.Binding(), right_binding, right_key_type);
			if (!protect_left && !protect_right && !bucket.protect_left && !bucket.protect_right) {
				UnionBindings(left_binding, right_binding, left_key_type, binding_parents, group_map);
			}
		}

		// Emit one EdgeInfo per (left_table, right_table) group.
		for (auto &lhs_entry : by_table_pair) {
			for (auto &rhs_entry : lhs_entry.second) {
				auto &bucket = rhs_entry.second;
				if (bucket.left_bindings.empty()) {
					continue;
				}

				auto key = MakeEdgeKey(lhs_entry.first, rhs_entry.first, bucket.left_bindings, bucket.right_bindings);
				if (!existed_edges.insert(std::move(key)).second) {
					continue;
				}

				auto *left_node = table_operator_manager.GetTableOperator(lhs_entry.first);
				auto *right_node = table_operator_manager.GetTableOperator(rhs_entry.first);
				if (!left_node || !right_node) {
					continue;
				}

				AddEdgePair(*left_node, std::move(bucket.left_bindings), *right_node, std::move(bucket.right_bindings),
				            std::move(bucket.types), protect_left || bucket.protect_left,
				            protect_right || bucket.protect_right);
			}
		}
		if (table_operator_manager.HasRuntimeCTEInputs() && !config.enable_materialized_cte_lifting &&
		    join.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			AddCTEReceiverEdges(comp_join);
		}
	}

	// Finalize table_groups by resolving root bindings.
	for (auto &entry : group_map) {
		ColumnBinding rep = FindBindingRoot(entry.first, binding_parents);
		table_groups[entry.first] = group_map[rep];
	}
	return has_union_transfer;
}

//===--------------------------------------------------------------------===//
// BaseGraphManager — DiscoverEdges
//===--------------------------------------------------------------------===//

// Canonicalized "(table_a.col_a == table_b.col_b) is already represented by
// some edge" key: orientation-insensitive so a single lookup handles both
// directions.
struct CoveredColumnPair {
	idx_t lo_table, hi_table;
	ColumnBinding lo_col, hi_col;
	bool operator==(const CoveredColumnPair &o) const {
		return lo_table == o.lo_table && hi_table == o.hi_table && lo_col == o.lo_col && hi_col == o.hi_col;
	}
};
struct CoveredColumnPairHash {
	size_t operator()(const CoveredColumnPair &p) const {
		ColumnBindingHashFunc ch;
		return std::hash<idx_t> {}(p.lo_table) ^ (std::hash<idx_t> {}(p.hi_table) << 1U) ^ (ch(p.lo_col) << 2U) ^
		       (ch(p.hi_col) << 3U);
	}
};

static CoveredColumnPair MakeCoveredKey(idx_t t1, const ColumnBinding &c1, idx_t t2, const ColumnBinding &c2) {
	if (t1 <= t2) {
		return CoveredColumnPair {t1, t2, c1, c2};
	}
	return CoveredColumnPair {t2, t1, c2, c1};
}

void BaseGraphManager::DiscoverEdges() {
	// Add transitively-derived edges from the join-key equivalence classes.
	// If the query says A.x = B.x AND B.x = C.x, the user never wrote A.x = C.x
	// but the equality is implied — and the missing A↔C edge is exactly the
	// kind of short-circuit path predicate transfer wants, since flooding
	// propagates one edge per round.
	//
	// Judgement is per (column, column) pair, NOT per (table, table) pair:
	// two tables that are already connected via (a1, b1) still need a new
	// edge (a2, b2) if another equivalence class links a second pair of their
	// columns.

	// Seed `covered` with every column-pair already carried by an existing
	// edge. AddEdgePair keeps neighbor_matrix symmetric, so we only walk one
	// direction (lo_table → hi_table) to avoid double-counting. Subsequently,
	// `covered.insert(key).second` serves as both the "is this new?" check
	// and the "mark it present" step, so closure edges added in this pass
	// also prevent duplicate insertions from later equivalence classes.
	unordered_set<CoveredColumnPair, CoveredColumnPairHash> covered;
	for (auto &outer : neighbor_matrix) {
		idx_t t1 = outer.first;
		for (auto &inner : outer.second) {
			idx_t t2 = inner.first;
			if (t1 > t2) {
				continue;
			}
			for (auto &edge : inner.second) {
				for (idx_t k = 0; k < edge.left_bindings.size(); ++k) {
					covered.insert(MakeCoveredKey(t1, edge.left_bindings[k], t2, edge.right_bindings[k]));
				}
			}
		}
	}

	// When bundle_composite_edges is enabled, accumulate transitive column
	// pairs by (lo_table, hi_table) so that multiple equivalence classes
	// linking the SAME pair collapse into one composite edge.
	// When disabled, emit each pair as an independent single-key edge.
	struct PendingEdge {
		vector<ColumnBinding> lo_bindings;
		vector<ColumnBinding> hi_bindings;
		vector<LogicalType> types;
	};
	unordered_map<idx_t, unordered_map<idx_t, PendingEdge>> pending;

	// Iterate each JoinKeyTableGroup exactly once. table_groups has one entry
	// per binding, and multiple bindings in the same equivalence class share
	// one shared_ptr, so we dedup by pointer identity.
	unordered_set<JoinKeyTableGroup *> seen_groups;
	for (auto &entry : table_groups) {
		auto *group = entry.second.get();
		if (!group || !seen_groups.insert(group).second) {
			continue;
		}
		if (group->table_ids.size() < 2) {
			continue;
		}

		vector<pair<idx_t, ColumnBinding>> members(group->table_ids.begin(), group->table_ids.end());
		for (idx_t i = 0; i < members.size(); ++i) {
			for (idx_t j = i + 1; j < members.size(); ++j) {
				idx_t t1 = members[i].first;
				idx_t t2 = members[j].first;
				if (t1 == t2) {
					continue;
				}
				ColumnBinding c1 = members[i].second;
				ColumnBinding c2 = members[j].second;

				if (!covered.insert(MakeCoveredKey(t1, c1, t2, c2)).second) {
					continue; // Already represented by some edge.
				}

				if (config.bundle_composite_edges) {
					// Normalize to (lo, hi) so pairs across different
					// equivalence classes accumulate into one bucket.
					idx_t lo = t1, hi = t2;
					ColumnBinding lo_col = c1, hi_col = c2;
					if (lo > hi) {
						std::swap(lo, hi);
						std::swap(lo_col, hi_col);
					}
					auto &pe = pending[lo][hi];
					pe.lo_bindings.push_back(lo_col);
					pe.hi_bindings.push_back(hi_col);
					pe.types.push_back(group->return_type);
				} else {
					auto *table_a = table_operator_manager.GetTableOperator(t1);
					auto *table_b = table_operator_manager.GetTableOperator(t2);
					D_ASSERT(table_a && table_b);
					AddEdgePair(*table_a, {c1}, *table_b, {c2}, {group->return_type},
					            /*protect_left=*/false, /*protect_right=*/false);
				}
			}
		}
	}

	for (auto &outer : pending) {
		idx_t lo = outer.first;
		for (auto &inner : outer.second) {
			idx_t hi = inner.first;
			auto *table_lo = table_operator_manager.GetTableOperator(lo);
			auto *table_hi = table_operator_manager.GetTableOperator(hi);
			D_ASSERT(table_lo && table_hi);
			AddEdgePair(*table_lo, std::move(inner.second.lo_bindings), *table_hi, std::move(inner.second.hi_bindings),
			            std::move(inner.second.types),
			            /*protect_left=*/false, /*protect_right=*/false);
		}
	}

	if (config.bundle_composite_edges) {
		BundleCompositeEdges();
	}
}

void BaseGraphManager::BundleCompositeEdges() {
	struct EdgeBundle {
		bool protect_left;
		bool protect_right;
		vector<ColumnBinding> left_bindings;
		vector<ColumnBinding> right_bindings;
		vector<LogicalType> return_types;
	};

	for (auto &outer : neighbor_matrix) {
		idx_t left_id = outer.first;
		for (auto &inner : outer.second) {
			idx_t right_id = inner.first;
			if (left_id >= right_id || inner.second.size() < 2) {
				continue;
			}

			vector<EdgeBundle> bundles;
			for (auto &edge : inner.second) {
				auto bundle_it = std::find_if(bundles.begin(), bundles.end(), [&](const EdgeBundle &bundle) {
					return bundle.protect_left == edge.protect_left && bundle.protect_right == edge.protect_right;
				});
				if (bundle_it == bundles.end()) {
					bundles.push_back({edge.protect_left, edge.protect_right, {}, {}, {}});
					bundle_it = bundles.end() - 1;
				}

				for (idx_t key_idx = 0; key_idx < edge.KeyCount(); key_idx++) {
					bool duplicate = false;
					for (idx_t existing_idx = 0; existing_idx < bundle_it->left_bindings.size(); existing_idx++) {
						if (bundle_it->left_bindings[existing_idx] == edge.left_bindings[key_idx] &&
						    bundle_it->right_bindings[existing_idx] == edge.right_bindings[key_idx]) {
							duplicate = true;
							break;
						}
					}
					if (duplicate) {
						continue;
					}
					bundle_it->left_bindings.push_back(edge.left_bindings[key_idx]);
					bundle_it->right_bindings.push_back(edge.right_bindings[key_idx]);
					bundle_it->return_types.push_back(edge.return_types[key_idx]);
				}
			}

			auto *left_table = table_operator_manager.GetTableOperator(left_id);
			auto *right_table = table_operator_manager.GetTableOperator(right_id);
			D_ASSERT(left_table && right_table);

			vector<EdgeInfo> merged;
			merged.reserve(bundles.size());
			for (auto &bundle : bundles) {
				EdgeInfo edge(std::move(bundle.return_types), *left_table, std::move(bundle.left_bindings),
				              *right_table, std::move(bundle.right_bindings));
				edge.protect_left = bundle.protect_left;
				edge.protect_right = bundle.protect_right;
				merged.push_back(std::move(edge));
			}
			inner.second = std::move(merged);

			auto reverse_outer = neighbor_matrix.find(right_id);
			D_ASSERT(reverse_outer != neighbor_matrix.end());
			auto reverse_inner = reverse_outer->second.find(left_id);
			D_ASSERT(reverse_inner != reverse_outer->second.end());
			reverse_inner->second.clear();
			reverse_inner->second.reserve(inner.second.size());
			for (auto &edge : inner.second) {
				reverse_inner->second.push_back(edge.Flip());
			}
		}
	}
}

//===--------------------------------------------------------------------===//
// BaseGraphManager — Debug output
//===--------------------------------------------------------------------===//

string BaseGraphManager::EdgesToString() const {
	stringstream ss;
	ss << "all_edges=(";
	for (const auto &a : neighbor_matrix) {
		ss << "\n\t From " << a.first << ": ";
		for (const auto &b : a.second) {
			ss << "\n\t\t To " << b.first << " ->";
			for (const auto &edge : b.second) {
				ss << edge.ToString() << ", ";
			}
		}
	}
	ss << ")\n";
	return ss.str();
}

//===--------------------------------------------------------------------===//
// TransferStep — Debug output
//===--------------------------------------------------------------------===//

string TransferStep::ToString() const {
	stringstream ss;
	ss << "((table=" << TableOperatorManager::GetTableName(*table)
	   << ", table_id=" << TableOperatorManager::GetScalarTableIndex(*table) << ")\n";
	if (!create_bf.empty()) {
		ss << "create_bf=(";
		for (auto &edge : create_bf) {
			ss << "build=(";
			for (auto &col : edge->source_columns) {
				ss << col.ToString() << ", ";
			}
			ss << "), apply=(";
			for (auto &col : edge->dest_columns) {
				ss << col.ToString() << ", ";
			}
			ss << "), return_types=(";
			for (auto &rt : edge->return_types) {
				ss << rt.ToString() << ", ";
			}
			ss << ")\n";
		}
		ss << ")\n";
	}
	ss << ")";
	return ss.str();
}

} // namespace duckdb
