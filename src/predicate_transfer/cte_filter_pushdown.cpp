#include "predicate_transfer/cte_filter_pushdown.hpp"
#include "predicate_transfer/filter/table_filter.hpp"
#include "predicate_transfer/join_graph/filter_target.hpp"
#include "predicate_transfer/transfer_plan/excitation_graph/excitation_graph_manager.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"

namespace duckdb {
using predicate_transfer_graph::FilterTarget;
using predicate_transfer_graph::FindPredicateTargets;

static unique_ptr<Expression> InputValue(const FilterTarget &target) {
	if (target.input.type == LogicalOperatorType::LOGICAL_GET) {
		auto &scan = target.input.Cast<LogicalGet>();
		auto type = ScannerFilterSet::GetPushdownType(scan, target.binding);
		return type ? target.Value(*type) : nullptr;
	}
	auto slot = target.binding.column_index.GetIndex();
	if (target.input.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &types = target.input.Cast<LogicalCTERef>().chunk_types;
		return slot < types.size() ? target.Value(types[slot]) : nullptr;
	}
	if (target.input.type == LogicalOperatorType::LOGICAL_CHUNK_GET && slot < target.input.types.size()) {
		return target.Value(target.input.types[slot]);
	}
	return nullptr;
}

// Rebind a filter to one leaf only when every referenced value can be reproduced there.
static void VisitLeafPredicates(LogicalOperator &consumer, LogicalOperatorType leaf_type,
                                const std::function<void(LogicalOperator &, unique_ptr<Expression>)> &visit) {
	for (auto &expr : consumer.expressions) {
		if (expr->IsVolatile() || expr->CanThrow() || expr->HasSubquery() || expr->HasParameter()) {
			continue;
		}
		auto copy = expr->Copy();
		LogicalOperator *input = nullptr;
		bool complete = true;
		ExpressionIterator::VisitExpression<BoundReferenceExpression>(*expr, [&](auto &) { complete = false; });
		ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(copy, [&](auto &col, auto &part) {
			if (!complete) {
				return;
			}
			auto targets = FindPredicateTargets(*consumer.children.front(), col.Binding());
			if (col.Depth() || targets.size() != 1 || targets[0].input.type != leaf_type ||
			    (input && input != &targets[0].input)) {
				complete = false;
				return;
			}
			auto value = InputValue(targets[0]);
			if (!value || value->GetReturnType() != col.GetReturnType()) {
				complete = false;
				return;
			}
			input = &targets[0].input;
			part = std::move(value);
		});
		if (complete && input) {
			visit(*input, std::move(copy));
		}
	}
}

void CollectCTEPredicates(LogicalOperator &consumer, TableIndex cte, CTEPredicates &predicates) {
	if (consumer.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = consumer.Cast<LogicalCTERef>();
		if (ref.cte_index == cte) {
			predicates[ref.table_index];
		}
		return;
	}
	if (consumer.type == LogicalOperatorType::LOGICAL_FILTER) {
		VisitLeafPredicates(consumer, LogicalOperatorType::LOGICAL_CTE_REF, [&](LogicalOperator &input, auto predicate) {
			auto &ref = input.Cast<LogicalCTERef>();
			if (ref.cte_index == cte) {
				predicates[ref.table_index].push_back(std::move(predicate));
			}
		});
	}
	for (auto &child : consumer.children) {
		CollectCTEPredicates(*child, cte, predicates);
	}
}

static bool FilterCTEInput(unique_ptr<LogicalOperator> &op, LogicalOperator &target, unique_ptr<Expression> &filter) {
	if (op.get() == &target) {
		auto wrapper = make_uniq<LogicalFilter>(std::move(filter));
		wrapper->children.push_back(std::move(op));
		wrapper->ResolveOperatorTypes();
		op = std::move(wrapper);
		return true;
	}
	for (auto &child : op->children) {
		if (FilterCTEInput(child, target, filter)) {
			return true;
		}
	}
	return false;
}

static bool PushScanPredicate(LogicalGet &scan, unique_ptr<Expression> &predicate) {
	auto table = scan.GetTable();
	optional_idx slot;
	bool single = true;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(*predicate, [&](const auto &col) {
		auto pos = col.Binding().column_index.GetIndex();
		if (slot.IsValid() && pos != slot.GetIndex()) {
			single = false;
		}
		slot = pos;
	});
	if (single && slot.IsValid() && table && table->IsDuckTable() && scan.function.filter_pushdown) {
		ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(predicate, [&](auto &col, auto &expr) {
			expr = make_uniq<BoundReferenceExpression>(col.GetReturnType(), storage_t(0));
		});
		scan.table_filters.PushFilter(ProjectionIndex(slot.GetIndex()),
		                              make_uniq<ExpressionFilter>(std::move(predicate)));
		return true;
	}
	return false;
}

// Scan-level multi-column filters can be used only for statistics pruning.
// Keep cross-column expressions as real logical filters to restrict rows
// even when all the keys occur within the same row group.
static void InstallPredicate(unique_ptr<LogicalOperator> &definition, LogicalOperator &input,
                             unique_ptr<Expression> predicate, const CTEPredicateInstalled &on_install) {
	if (predicate->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &term : predicate->Cast<BoundConjunctionExpression>().GetChildrenMutable()) {
			InstallPredicate(definition, input, std::move(term), on_install);
		}
		return;
	}
	auto bound = on_install ? predicate->Copy() : nullptr;
	if (input.type == LogicalOperatorType::LOGICAL_GET && PushScanPredicate(input.Cast<LogicalGet>(), predicate)) {
		if (on_install) {
			on_install(input, *bound, true);
		}
		return;
	}
	const bool installed = FilterCTEInput(definition, input, predicate);
	D_ASSERT(installed);
	(void)installed;
	if (on_install) {
		on_install(input, *bound, false);
	}
}

// Later DuckDB passes can leave a key bound above a join after scan pushdown has run.
void PushTransferScanPredicates(LogicalOperator &root, TableOperatorManager &tables) {
	for (auto &child : root.children) {
		PushTransferScanPredicates(*child, tables);
	}
	if (root.type != LogicalOperatorType::LOGICAL_FILTER) {
		return;
	}
	auto *child = root.children[0].get();
	while (child->type == LogicalOperatorType::LOGICAL_PROJECTION || child->type == LogicalOperatorType::LOGICAL_FILTER) {
		child = child->children[0].get();
	}
	if (child->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	VisitLeafPredicates(root, LogicalOperatorType::LOGICAL_GET, [&](LogicalOperator &input, auto predicate) {
		if (tables.GetTableOperator(TableOperatorManager::GetScalarTableIndex(input)) == &input) {
			PushScanPredicate(input.Cast<LogicalGet>(), predicate);
		}
	});
}

idx_t PushCTEPredicates(unique_ptr<LogicalOperator> &definition, const vector<LogicalColumnDataGet *> &references,
                        const vector<ScanTransferFilter> &incoming, CTEPredicates &predicates, bool log) {
	for (auto &df : incoming) {
		if (df.bindings.empty()) {
			continue;
		}
		auto id = df.bindings.front().table_index;
		auto ref = std::find_if(references.begin(), references.end(), [&](auto *r) { return r->table_index == id; });
		if (ref == references.end()) {
			continue;
		}
		vector<unique_ptr<Expression>> args;
		for (auto &binding : df.bindings) {
			auto slot = binding.column_index.GetIndex();
			if (binding.table_index != id || slot >= (*ref)->types.size()) {
				break;
			}
			args.push_back(make_uniq<BoundColumnRefExpression>((*ref)->types[slot], binding));
		}
		if (args.size() == df.bindings.size()) {
			predicates[id].push_back(RPTTableFilter::MakeComposite(df.filter, std::move(args)));
		}
	}
	for (auto *ref : references) {
		predicates[ref->table_index];
	}
	return PushCTEPredicates(definition, predicates, log);
}

idx_t PushCTEPredicates(unique_ptr<LogicalOperator> &definition, const CTEPredicates &predicates, bool log,
                        const CTEPredicateInstalled &on_install) {
	if (predicates.empty() || std::any_of(predicates.begin(), predicates.end(),
	                                     [](const auto &entry) { return entry.second.empty(); })) {
		return 0;
	}
	definition->ResolveOperatorTypes();
	using SlotMap = unordered_map<idx_t, unique_ptr<Expression>>;
	unordered_map<LogicalOperator *, SlotMap> inputs;
	auto outputs = definition->GetColumnBindings();
	for (idx_t i = 0; i < outputs.size(); ++i) {
		for (auto &target : FindPredicateTargets(*definition, outputs[i])) {
			auto value = InputValue(target);
			if (value && value->GetReturnType() == definition->types[i]) {
				inputs[&target.input].emplace(i, std::move(value));
			}
		}
	}
	idx_t restricted_inputs = 0;
	for (auto &input : inputs) {
		vector<unique_ptr<Expression>> alternatives;
		for (auto &consumer : predicates) {
			vector<unique_ptr<Expression>> terms;
			for (auto &predicate : consumer.second) {
				auto copy = predicate->Copy();
				bool complete = true;
				ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
				    copy, [&](BoundColumnRefExpression &col, auto &expr) {
					    auto it = input.second.find(col.Binding().column_index.GetIndex());
					    if (col.Binding().table_index != consumer.first || it == input.second.end()) {
						    complete = false;
					    } else {
						    expr = it->second->Copy();
					    }
				    });
				if (complete) {
					terms.push_back(std::move(copy));
				}
			}
			if (terms.empty()) {
				break;
			}
			alternatives.push_back(
			    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(terms)));
		}
		if (alternatives.size() != predicates.size()) {
			continue;
		}
		auto either = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR, std::move(alternatives));
		if (log) {
			fprintf(stderr, "[CTE-Handoff] consumers=%llu -> scan=%s filter=%s\n",
			        static_cast<unsigned long long>(predicates.size()),
			        TableOperatorManager::GetTableName(*input.first).c_str(), either->ToString().c_str());
		}
		InstallPredicate(definition, *input.first, std::move(either), on_install);
		++restricted_inputs;
	}
	return restricted_inputs;
}
} // namespace duckdb
