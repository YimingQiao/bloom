#include "predicate_transfer/filter/table_filter.hpp"
#include "predicate_transfer/filter/bloom_filter.hpp"

#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/table_filter_function_helpers.hpp"

namespace duckdb {

struct RPTFilterFunctionData final : FunctionData {
	RPTFilterFunctionData(shared_ptr<RPTFilter> filter_p, vector<LogicalType> types_p)
	    : filter(std::move(filter_p)), types(std::move(types_p)) {
		for (idx_t i = 0; i < types.size(); ++i) {
			key_columns.push_back(i);
		}
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<RPTFilterFunctionData>(filter, types);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<RPTFilterFunctionData>();
		return filter.get() == other.filter.get() && types == other.types;
	}

	shared_ptr<RPTFilter> filter;
	vector<LogicalType> types;
	vector<idx_t> key_columns;
};

struct OwnedPrefixRangeFunctionData final : PrefixRangeFunctionData {
	OwnedPrefixRangeFunctionData(shared_ptr<RPTFilter> owner_p, PrefixRangeFilter &filter_p,
	                             const LogicalType &input_type_p)
	    : PrefixRangeFunctionData(&filter_p, true, string(), input_type_p, 0.0f, idx_t(0)), owner(std::move(owner_p)) {
	}

	unique_ptr<FunctionData> Copy() const override {
		auto &adapter = static_cast<DuckDBPrefixRangeFilterAdapter &>(*owner);
		return make_uniq<OwnedPrefixRangeFunctionData>(owner, adapter.GetPrefixRangeFilter(), key_type);
	}

	bool Equals(const FunctionData &other) const override {
		return PrefixRangeFunctionData::Equals(other);
	}

	shared_ptr<RPTFilter> owner;
};

static void RPTFilterExecute(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &expression = state.expr.Cast<BoundFunctionExpression>();
	auto &data = expression.BindInfo()->Cast<RPTFilterFunctionData>();
	if (!data.filter || !data.filter->IsValid()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
		ConstantVector::GetData<bool>(result)[0] = true;
		ConstantVector::SetNull(result, false);
		return;
	}
	size_t result_count = 0;
	data.filter->Lookup(args, data.key_columns, result, result_count);
}

struct RPTFilterSelectState final : FunctionLocalState {
	SelectionVector scratch;
	unique_ptr<SelectivityOptionalFilterState::SelectivityStats> stats;
};

static unique_ptr<FunctionLocalState> InitRPTFilterSelect(ExpressionState &, const BoundFunctionExpression &,
                                                          FunctionData *bind_data) {
	auto state = make_uniq<RPTFilterSelectState>();
	if (bind_data->Cast<RPTFilterFunctionData>().key_columns.size() > 1) {
		float threshold;
		idx_t vectors;
		GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::BF, threshold, vectors);
		state->stats = make_uniq<SelectivityOptionalFilterState::SelectivityStats>(vectors, threshold);
	}
	return std::move(state);
}

static idx_t RPTFilterSelect(DataChunk &args, ExpressionState &state, optional_ptr<const SelectionVector> sel,
                             optional_ptr<SelectionVector> true_sel, optional_ptr<SelectionVector> false_sel) {
	const auto &data = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<RPTFilterFunctionData>();
	if (!data.filter || !data.filter->IsValid()) {
		return SetAllTrueSelection(args.size(), sel, true_sel, false_sel);
	}
	auto &local_state = ExecuteFunctionState::GetFunctionState(state)->Cast<RPTFilterSelectState>();
	if (local_state.stats && !local_state.stats->IsActive()) {
		local_state.stats->Update(0, 0);
		return SetAllTrueSelection(args.size(), sel, true_sel, false_sel);
	}
	auto &local =
	    GetFilterResultSelection(args.size(), sel, sel && false_sel ? nullptr : true_sel, local_state.scratch);
	size_t matches = 0;
	data.filter->Lookup(args, data.key_columns, local, matches);
	if (local_state.stats) {
		local_state.stats->Update(matches, args.size());
	}
	if (sel && true_sel && false_sel) {
		// Either output can alias the input. Read each row before compacting it.
		idx_t pass = 0, fail = 0;
		for (idx_t i = 0; i < args.size(); ++i) {
			const auto row = sel->get_index(i);
			if (pass < matches && local.get_index(pass) == i) {
				true_sel->set_index(pass++, row);
			} else {
				false_sel->set_index(fail++, row);
			}
		}
		return matches;
	}
	return TranslateSelection(args.size(), sel, local, matches, true_sel, false_sel);
}

static FilterPropagateResult RPTFilterPrune(const FunctionStatisticsPruneInput &input) {
	if (!input.bind_data) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	auto &data = input.bind_data->Cast<RPTFilterFunctionData>();
	if (!data.filter || !data.filter->IsValid()) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	if (data.key_columns.size() != 1) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	if (auto prefix = dynamic_cast<DuckDBPrefixRangeFilterAdapter *>(data.filter.get())) {
		PrefixRangeFunctionData native(&prefix->GetPrefixRangeFilter(), true, string(), data.types[0], 0.0f, 0);
		return PrefixRangeScalarFun::FilterPrune({input.function, &native, input.child_stats});
	}
	auto stats = input.ChildStats(0);
	return stats ? data.filter->CheckStatistics(*stats) : FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

static unique_ptr<FunctionData> RPTFilterBind(BindScalarFunctionInput &) {
	throw BinderException("Bloom transfer filters are for internal use only");
}

static void RPTFilterSerialize(Serializer &, const optional_ptr<FunctionData>, const BoundScalarFunction &) {
	// Runtime filter state belongs to this process and is not serialized.
}

static unique_ptr<FunctionData> RPTFilterDeserialize(Deserializer &, BoundScalarFunction &function) {
	// Match DuckDB's runtime table filters: a deserialized plan does not retain
	// process-local filter state. The original joins still enforce membership.
	return make_uniq<RPTFilterFunctionData>(nullptr, function.GetArguments());
}

static ScalarFunction RPTFilterScalarFunction(const vector<LogicalType> &types, bool variadic = false) {
	ScalarFunction function("__internal_bloom_rpt_filter", types, LogicalType::BOOLEAN, RPTFilterExecute, RPTFilterBind,
	                        nullptr, nullptr, variadic ? LogicalType::ANY : LogicalType::INVALID);
	function.GetSignature().GetParameter(0).SetName("col");
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetInitStateCallback(InitRPTFilterSelect);
	function.SetSelectCallback(RPTFilterSelect);
	if (types.size() == 1) {
		function.SetFilterPruneCallback(RPTFilterPrune);
	}
	function.SetSerializeCallback(RPTFilterSerialize);
	function.SetDeserializeCallback(RPTFilterDeserialize);
	return function;
}

void RPTTableFilter::RegisterFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(RPTFilterScalarFunction({LogicalType::ANY}, true));
}

unique_ptr<Expression> RPTTableFilter::MakeComposite(shared_ptr<RPTFilter> filter,
                                                     vector<unique_ptr<Expression>> arguments) {
	vector<LogicalType> types;
	for (auto &argument : arguments) {
		types.push_back(argument->GetReturnType());
	}
	auto function = RPTFilterScalarFunction(types);
	auto data = make_uniq<RPTFilterFunctionData>(std::move(filter), std::move(types));
	return make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments), std::move(data));
}

unique_ptr<ExpressionFilter> RPTTableFilter::GetFilter(float selectivity_threshold, idx_t n_vectors_to_check) const {
	if (auto prefix_filter = dynamic_cast<DuckDBPrefixRangeFilterAdapter *>(filter_.get())) {
		auto function = PrefixRangeScalarFun::GetFunction(input_type_);
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(make_uniq<BoundReferenceExpression>(input_type_, storage_t(0)));
		auto bind_data =
		    make_uniq<OwnedPrefixRangeFunctionData>(filter_, prefix_filter->GetPrefixRangeFilter(), input_type_);
		unique_ptr<Expression> expression = make_uniq<BoundFunctionExpression>(
		    BoundScalarFunction(function), std::move(arguments), std::move(bind_data));
		if (selectivity_threshold < 1.0f) {
			expression = CreateSelectivityOptionalFilterExpression(std::move(expression), input_type_,
			                                                       selectivity_threshold, n_vectors_to_check);
		}
		return make_uniq<ExpressionFilter>(std::move(expression));
	}
	if (auto duckdb_filter = dynamic_cast<DuckDBBloomFilterAdapter *>(filter_.get())) {
		auto function = BloomFilterScalarFun::GetFunction(input_type_);
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(make_uniq<BoundReferenceExpression>(input_type_, storage_t(0)));
		// DuckDB 2.0 retains a shared filter. Alias the adapter's ownership so
		// native FunctionData copies keep its embedded BloomFilter alive too.
		auto bind_data =
		    make_uniq<BloomFilterFunctionData>(shared_ptr<const BloomFilter>(filter_, &duckdb_filter->GetBloomFilter()),
		                                       true, string(), input_type_, 0.0f, idx_t(0));
		unique_ptr<Expression> expression = make_uniq<BoundFunctionExpression>(
		    BoundScalarFunction(function), std::move(arguments), std::move(bind_data));
		if (selectivity_threshold < 1.0f) {
			expression = CreateSelectivityOptionalFilterExpression(std::move(expression), input_type_,
			                                                       selectivity_threshold, n_vectors_to_check);
		}
		return make_uniq<ExpressionFilter>(std::move(expression));
	}

	auto function = RPTFilterScalarFunction({input_type_});

	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(make_uniq<BoundReferenceExpression>(input_type_, storage_t(0)));
	auto bind_data = make_uniq<RPTFilterFunctionData>(filter_, vector<LogicalType> {input_type_});
	unique_ptr<Expression> expression =
	    make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments), std::move(bind_data));

	if (selectivity_threshold < 1.0f) {
		expression = CreateSelectivityOptionalFilterExpression(std::move(expression), input_type_,
		                                                       selectivity_threshold, n_vectors_to_check);
	}
	return make_uniq<ExpressionFilter>(std::move(expression));
}

} // namespace duckdb
