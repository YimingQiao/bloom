#define DUCKDB_EXTENSION_MAIN

#include "bloom_extension.hpp"
#include "predicate_transfer/bound_plan_rewriter.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "predicate_transfer/cardinality_estimation/prepared_sampler.hpp"
#include "predicate_transfer/config.hpp"
#include "predicate_transfer/predicate_transfer_optimizer.hpp"
#include "predicate_transfer/bloom_log.hpp"
#include "predicate_transfer/filter/table_filter.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/parsed_data/sample_options.hpp"

#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <iostream>
#include <limits>

namespace duckdb {

static bool EnvFlagDefault(const char *name, bool fallback) {
	const char *value = std::getenv(name);
	if (!value) {
		return fallback;
	}
	if (StringUtil::CIEquals(value, "1") || StringUtil::CIEquals(value, "true")) {
		return true;
	}
	if (StringUtil::CIEquals(value, "0") || StringUtil::CIEquals(value, "false")) {
		return false;
	}
	throw InvalidInputException("Environment variable %s must be 'true', 'false', '1', or '0'", name);
}

static string EnvStringDefault(const char *name, const char *fallback) {
	const char *value = std::getenv(name);
	return value ? string(value) : string(fallback);
}

static idx_t EnvUBigIntDefault(const char *name, idx_t fallback) {
	const char *value = std::getenv(name);
	if (!value || !*value) {
		return fallback;
	}
	if (*value == '-') {
		throw InvalidInputException("Environment variable %s is not a valid unsigned integer", name);
	}
	errno = 0;
	char *end = nullptr;
	auto parsed = std::strtoull(value, &end, 10);
	if (errno == ERANGE || end == value || *end != '\0' || parsed > std::numeric_limits<idx_t>::max()) {
		throw InvalidInputException("Environment variable %s is not a valid unsigned integer", name);
	}
	return static_cast<idx_t>(parsed);
}

static double EnvDoubleDefault(const char *name, double fallback) {
	const char *value = std::getenv(name);
	if (!value || !*value) {
		return fallback;
	}
	errno = 0;
	char *end = nullptr;
	auto parsed = std::strtod(value, &end);
	if (errno == ERANGE || end == value || *end != '\0' || !std::isfinite(parsed)) {
		throw InvalidInputException("Environment variable %s is not a valid finite number", name);
	}
	return parsed;
}

static string ReadChoice(const Value &value, const char *setting, const char *left, const char *right) {
	auto choice = StringUtil::Lower(value.GetValue<string>());
	if (choice != left && choice != right) {
		throw InvalidInputException("%s must be '%s' or '%s'", setting, left, right);
	}
	return choice;
}

static RPTSamplingMode ReadSampleMode(const Value &value) {
	return ReadChoice(value, "bloom_sample_mode", "prepared", "instant") == "prepared" ? RPTSamplingMode::PREPARED
	                                                                                   : RPTSamplingMode::INSTANT;
}

static RPTInstantAccessMode ReadInstantAccess(const Value &value) {
	return ReadChoice(value, "bloom_instant_access", "scattered", "block") == "scattered"
	           ? RPTInstantAccessMode::SCATTERED
	           : RPTInstantAccessMode::BLOCK;
}

static RPTExcitationMode ReadExcitationMode(const Value &value) {
	return ReadChoice(value, "bloom_excitation_mode", "table_size", "join_key_ndv") == "table_size"
	           ? RPTExcitationMode::TABLE_SIZE
	           : RPTExcitationMode::JOIN_KEY_NDV;
}

static void ValidateSampleMode(ClientContext &, SetScope, Value &value) {
	ReadSampleMode(value);
}

static void ValidateInstantAccess(ClientContext &, SetScope, Value &value) {
	ReadInstantAccess(value);
}

static void ValidateExcitationMode(ClientContext &, SetScope, Value &value) {
	ReadExcitationMode(value);
}

static void ValidateUnsignedRange(Value &value, const char *setting, idx_t maximum) {
	auto number = value.GetValue<idx_t>();
	if (number == 0 || number > maximum) {
		throw InvalidInputException("%s must be between 1 and %llu", setting, maximum);
	}
}

static void ValidateSampleSize(ClientContext &, SetScope, Value &value) {
	ValidateUnsignedRange(value, "bloom_sample_size", SampleOptions::MAX_SAMPLE_ROWS);
}

static void ValidateInstantAccessPoints(ClientContext &, SetScope, Value &value) {
	ValidateUnsignedRange(value, "bloom_instant_access_points", 1000000);
}

static void ValidateInstantRowsPerAccess(ClientContext &, SetScope, Value &value) {
	ValidateUnsignedRange(value, "bloom_instant_rows_per_access", 1000000);
}

static void ValidateInstantBlockWindows(ClientContext &, SetScope, Value &value) {
	ValidateUnsignedRange(value, "bloom_instant_block_windows", 1000000);
}

static void ValidateInstantParquetRowGroups(ClientContext &, SetScope, Value &value) {
	ValidateUnsignedRange(value, "bloom_instant_parquet_row_groups", 1000000);
}

static void ValidateUnitInterval(Value &value, const char *setting) {
	auto number = value.GetValue<double>();
	if (!std::isfinite(number) || number < 0.0 || number > 1.0) {
		throw InvalidInputException("%s must be finite and between 0 and 1", setting);
	}
}

static void ValidateInMemorySampleSize(ClientContext &, SetScope, Value &value) {
	ValidateUnsignedRange(value, "bloom_in_memory_sample_size", SampleOptions::MAX_SAMPLE_ROWS);
}

static void ValidateExcitationThreshold(ClientContext &, SetScope, Value &value) {
	ValidateUnitInterval(value, "bloom_excitation_threshold");
}

BloomOptimizerExtension::BloomOptimizerExtension() {
	optimize_function = Optimize;
}

struct RPTSamplePreloadGlobalState : public GlobalTableFunctionState {
	bool finished = false;
};

static unique_ptr<FunctionData> RPTSamplePreloadBind(ClientContext &context, TableFunctionBindInput &input,
                                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("loaded_samples");
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> RPTSamplePreloadInit(ClientContext &context,
                                                                 TableFunctionInitInput &input) {
	return make_uniq<RPTSamplePreloadGlobalState>();
}

static void RPTSamplePreloadFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	if (!input.global_state) {
		input.async_result = AsyncResultType::FINISHED;
		return;
	}
	auto &state = input.global_state->Cast<RPTSamplePreloadGlobalState>();
	if (state.finished) {
		input.async_result = AsyncResultType::FINISHED;
		return;
	}
	Value setting;
	RPTSamplingConfig sampling;
	if (context.TryGetCurrentSetting("bloom_sample_size", setting)) {
		sampling.target_rows = setting.GetValue<idx_t>();
	}
	if (context.TryGetCurrentSetting("bloom_sample_cache_dir", setting)) {
		sampling.prepared_cache_dir = setting.ToString();
	}
	if (context.TryGetCurrentSetting("bloom_sample_seed", setting)) {
		sampling.seed = setting.GetValue<idx_t>();
	}
	auto loaded = PreloadPreparedSamples(context, sampling);
	output.data[0].SetValue(0, Value::UBIGINT(loaded));
	output.SetChildCardinality(1);
	state.finished = true;
	input.async_result = AsyncResultType::HAVE_MORE_OUTPUT;
}

void BloomOptimizerExtension::Optimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	Value setting;
	if (input.context.TryGetCurrentSetting("enable_bloom", setting) && !setting.GetValue<bool>()) {
		return;
	}
	// Never sample or materialize while preparing a statement. Data-dependent
	// prepared statements are rebound and optimized again at EXECUTE time.
	if (plan->type == LogicalOperatorType::LOGICAL_PREPARE) {
		return;
	}
	// EXPLAIN must only inspect DuckDB's native plan. Bloom executes selected
	// subtrees during optimization, which would make even a plain EXPLAIN scan
	// data and evaluate volatile expressions. EXPLAIN ANALYZE follows the same
	// rule so every EXPLAIN variant consistently bypasses Bloom.
	if (plan->type == LogicalOperatorType::LOGICAL_EXPLAIN) {
		return;
	}

	RPTOptimizerConfig config;
	if (input.context.TryGetCurrentSetting("bloom_sample_cache_dir", setting)) {
		config.sampling.prepared_cache_dir = setting.ToString();
	}
	if (input.context.TryGetCurrentSetting("bloom_sample_size", setting)) {
		ValidateUnsignedRange(setting, "bloom_sample_size", SampleOptions::MAX_SAMPLE_ROWS);
		config.sampling.target_rows = setting.GetValue<idx_t>();
	}
	if (input.context.TryGetCurrentSetting("bloom_in_memory_sample_size", setting)) {
		ValidateUnsignedRange(setting, "bloom_in_memory_sample_size", SampleOptions::MAX_SAMPLE_ROWS);
		config.sampling.in_memory_sample_size = setting.GetValue<idx_t>();
	}
	if (input.context.TryGetCurrentSetting("bloom_filter_profiling", setting)) {
		config.sampling.filter_profiling = setting.GetValue<bool>();
	}
	if (input.context.TryGetCurrentSetting("bloom_sample_mode", setting)) {
		config.sampling.mode = ReadSampleMode(setting);
	}
	if (input.context.TryGetCurrentSetting("bloom_instant_access", setting)) {
		config.sampling.instant_access = ReadInstantAccess(setting);
	}
	if (input.context.TryGetCurrentSetting("bloom_instant_snapshot", setting)) {
		config.sampling.instant_snapshot = setting.GetValue<bool>();
	}
	if (input.context.TryGetCurrentSetting("bloom_instant_access_points", setting)) {
		ValidateUnsignedRange(setting, "bloom_instant_access_points", 1000000);
		config.sampling.instant_access_points = setting.GetValue<idx_t>();
	}
	if (input.context.TryGetCurrentSetting("bloom_instant_rows_per_access", setting)) {
		ValidateUnsignedRange(setting, "bloom_instant_rows_per_access", 1000000);
		config.sampling.instant_rows_per_access = setting.GetValue<idx_t>();
	}
	if (input.context.TryGetCurrentSetting("bloom_instant_block_windows", setting)) {
		ValidateUnsignedRange(setting, "bloom_instant_block_windows", 1000000);
		config.sampling.instant_block_windows = setting.GetValue<idx_t>();
	}
	if (input.context.TryGetCurrentSetting("bloom_instant_parquet_row_groups", setting)) {
		ValidateUnsignedRange(setting, "bloom_instant_parquet_row_groups", 1000000);
		config.sampling.instant_parquet_row_groups = setting.GetValue<idx_t>();
	}
	if (input.context.TryGetCurrentSetting("bloom_sample_seed", setting)) {
		config.sampling.seed = setting.GetValue<idx_t>();
	}
	if (input.context.TryGetCurrentSetting("bloom_sample_memory_cache", setting)) {
		config.sampling.prepared_memory_cache = setting.GetValue<bool>();
	}
	if (input.context.TryGetCurrentSetting("bloom_protect_topn_scan", setting)) {
		config.protect_topn_scan = setting.GetValue<bool>();
	}
	if (input.context.TryGetCurrentSetting("bloom_log_transfer_steps", setting)) {
		config.log_transfer_steps = setting.GetValue<bool>();
	}
	if (input.context.TryGetCurrentSetting("bloom_activate_small_tables", setting)) {
		config.activate_small_tables = setting.GetValue<bool>();
	}
	if (input.context.TryGetCurrentSetting("bloom_excitation_threshold", setting)) {
		ValidateUnitInterval(setting, "bloom_excitation_threshold");
		config.excitation_threshold = setting.GetValue<double>();
	}
	if (input.context.TryGetCurrentSetting("bloom_excitation_mode", setting)) {
		config.excitation_mode = ReadExcitationMode(setting);
	}
	if (input.context.TryGetCurrentSetting("bloom_cte_lifting", setting)) {
		config.enable_materialized_cte_lifting = setting.GetValue<bool>();
	}

	if (input.context.TryGetCurrentSetting("bloom_late_materialize", setting)) {
		config.late_materialize_flag = setting.GetValue<bool>();
	}

	if (input.context.TryGetCurrentSetting("bloom_filter_cost_rows_per_ms", setting)) {
		config.sampling.filter_cost_rows_per_ms = setting.GetValue<double>();
		if (!std::isfinite(config.sampling.filter_cost_rows_per_ms) || config.sampling.filter_cost_rows_per_ms < 0) {
			throw InvalidInputException("bloom_filter_cost_rows_per_ms must be finite and nonnegative");
		}
		if (config.sampling.filter_cost_rows_per_ms > 0) {
			config.sampling.filter_profiling = true;
		}
	}

	PredicateTransferOptimizer optimizer(input.optimizer, input.context, config);
	plan = optimizer.Optimize(std::move(plan));
	if (!Optimizer::OptimizerDisabled(input.context, OptimizerType::JOIN_ORDER)) {
		FactorMembershipProducts(input.context, plan);
	}
	if (input.context.config.enable_profiler || config.log_transfer_steps) {
		const auto &debug_info = optimizer.GetDebugInfo();
		if (!debug_info.empty()) {
			std::cerr << debug_info << '\n';
		}
	}
}

static void LoadInternal(ExtensionLoader &loader) {
	auto &db = loader.GetDatabaseInstance();
	auto &config = DBConfig::GetConfig(db);
	RegisterBloomLogType(db);
	RPTTableFilter::RegisterFunction(loader);

	config.AddExtensionOption("enable_bloom", "Enable the Bloom optimizer", LogicalType::BOOLEAN,
	                          Value::BOOLEAN(EnvFlagDefault("BLOOM_ENABLE", true)));
	config.AddExtensionOption("bloom_alternative_key_hash_join", "Rewrite alternative equality keys as a hash join",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));
	config.AddExtensionOption("bloom_sample_cache_dir",
	                          "Prepared-sample cache directory ('auto' stores it beside the database)",
	                          LogicalType::VARCHAR, Value(EnvStringDefault("BLOOM_SAMPLE_CACHE_DIR", "auto")));
	config.AddExtensionOption("bloom_sample_size", "Target rows for prepared, block, and Parquet sampling",
	                          LogicalType::UBIGINT, Value::UBIGINT(EnvUBigIntDefault("BLOOM_SAMPLE_SIZE", 10000)),
	                          ValidateSampleSize);
	config.AddExtensionOption(
	    "bloom_in_memory_sample_size", "Maximum uniformly sampled rows per in-memory CDC", LogicalType::UBIGINT,
	    Value::UBIGINT(EnvUBigIntDefault("BLOOM_IN_MEMORY_SAMPLE_SIZE", 4096)), ValidateInMemorySampleSize);
	config.AddExtensionOption(
	    "bloom_filter_cost_rows_per_ms",
	    "Schedule by (filter milliseconds + 2 * output rows / coefficient) * output rows; zero selects by output rows alone",
	    LogicalType::DOUBLE, Value::DOUBLE(RPTSamplingConfig().filter_cost_rows_per_ms));
	config.AddExtensionOption("bloom_filter_profiling",
	                          "Profile pending predicates and transfer filters on a common cached sample",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption("bloom_sample_mode", "Base-table sampling mode: 'prepared' or 'instant'",
	                          LogicalType::VARCHAR, Value(EnvStringDefault("BLOOM_SAMPLE_MODE", "instant")),
	                          ValidateSampleMode);
	config.AddExtensionOption(
	    "bloom_instant_access",
	    "Native-storage instant access policy: 'scattered' (resident data) or 'block' (cold data)",
	    LogicalType::VARCHAR, Value(EnvStringDefault("BLOOM_INSTANT_ACCESS", "scattered")), ValidateInstantAccess);
	config.AddExtensionOption(
	    "bloom_instant_snapshot",
	    "Use the active transaction snapshot for native instant samples instead of direct base-storage reads",
	    LogicalType::BOOLEAN, Value::BOOLEAN(EnvFlagDefault("BLOOM_INSTANT_SNAPSHOT", false)));
	config.AddExtensionOption("bloom_instant_access_points",
	                          "Stratified access points used by scattered instant sampling", LogicalType::UBIGINT,
	                          Value::UBIGINT(EnvUBigIntDefault("BLOOM_INSTANT_ACCESS_POINTS", 256)),
	                          ValidateInstantAccessPoints);
	config.AddExtensionOption(
	    "bloom_instant_rows_per_access", "Contiguous rows decoded at each scattered access point", LogicalType::UBIGINT,
	    Value::UBIGINT(EnvUBigIntDefault("BLOOM_INSTANT_ROWS_PER_ACCESS", 32)), ValidateInstantRowsPerAccess);
	config.AddExtensionOption(
	    "bloom_instant_block_windows", "Block-aligned windows used by cold instant sampling", LogicalType::UBIGINT,
	    Value::UBIGINT(EnvUBigIntDefault("BLOOM_INSTANT_BLOCK_WINDOWS", 16)), ValidateInstantBlockWindows);
	config.AddExtensionOption(
	    "bloom_instant_parquet_row_groups", "Stratified Parquet row groups sampled per table", LogicalType::UBIGINT,
	    Value::UBIGINT(EnvUBigIntDefault("BLOOM_INSTANT_PARQUET_ROW_GROUPS", 8)), ValidateInstantParquetRowGroups);
	config.AddExtensionOption("bloom_sample_seed", "Reproducible sampling seed", LogicalType::UBIGINT,
	                          Value::UBIGINT(EnvUBigIntDefault("BLOOM_SAMPLE_SEED", 2)));
	config.AddExtensionOption("bloom_sample_memory_cache",
	                          "Cache prepared samples in the process object cache to skip disk reloads across queries "
	                          "(advanced)",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(EnvFlagDefault("BLOOM_SAMPLE_MEMORY_CACHE", true)));
	config.AddExtensionOption("bloom_protect_topn_scan", "Keep ranked table scans available to TopN during execution",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));
	config.AddExtensionOption("bloom_log_transfer_steps", "Log the transfer plan to stderr for debugging",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(EnvFlagDefault("BLOOM_LOG_TRANSFER_STEPS", false)));
	config.AddExtensionOption("bloom_activate_small_tables",
	                          "Initially activate connected base scans with at most 2048 rows and at most half the geometric mean base scan size",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(RPTOptimizerConfig().activate_small_tables));
	config.AddExtensionOption(
	    "bloom_excitation_threshold", "Re-excite below this fraction of the preceding cardinality", LogicalType::DOUBLE,
	    Value::DOUBLE(EnvDoubleDefault("BLOOM_EXCITATION_THRESHOLD", 0.9)), ValidateExcitationThreshold);
	config.AddExtensionOption(
	    "bloom_excitation_mode",
	    "Repeated-transfer information criterion: 'table_size' or exact 'join_key_ndv' equality domains",
	    LogicalType::VARCHAR, Value(EnvStringDefault("BLOOM_EXCITATION_MODE", "table_size")), ValidateExcitationMode);
	config.AddExtensionOption("bloom_cte_lifting", "Eagerly materialize eligible CTEs so their results can send filters",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption("bloom_late_min_byte_ratio", "Threshold for selectivity-adjusted deferred bytes per retained byte in the width-based late materialization rule",
	                          LogicalType::DOUBLE, Value::DOUBLE(2.0),
	                          [](ClientContext &, SetScope, Value &v) {
		                          auto ratio = v.GetValue<double>();
		                          if (!std::isfinite(ratio) || ratio < 0) {
			                          throw InvalidInputException("bloom_late_min_byte_ratio must be finite and nonnegative");
		                          }
	                          });
	config.AddExtensionOption(
	    "bloom_late_materialize",
	    "Defer eligible VARCHAR payloads during predicate transfer",
	    LogicalType::BOOLEAN, Value::BOOLEAN(EnvFlagDefault("BLOOM_LATE_MATERIALIZE", true)));

	TableFunction preload_samples("bloom_preload_samples", {}, RPTSamplePreloadFunction, RPTSamplePreloadBind,
	                              RPTSamplePreloadInit);
	loader.RegisterFunction(preload_samples);

	// A pre-optimizer callback invalidates DuckDB's decorrelated CTE dependencies even when it makes no edits.
	PlannerExtension planner;
	planner.post_bind_function = RewriteBloomBoundStatement;
	config.GetCallbackManager().Register(std::move(planner));
	config.GetCallbackManager().Register(BloomOptimizerExtension());
}

void BloomExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

string BloomExtension::Name() {
	return "bloom";
}

string BloomExtension::Version() const {
#ifdef EXT_VERSION_BLOOM
	return EXT_VERSION_BLOOM;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(bloom, loader) {
	duckdb::LoadInternal(loader);
}
}
