cmake_minimum_required(VERSION 3.10)

set(TARGET_NAME bloom)

set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

set(CMAKE_CXX_STANDARD
    "17"
    CACHE STRING "C++ standard to enforce")
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include_directories(src/include)

set(INSTANT_SAMPLER_SOURCES
    src/predicate_transfer/cardinality_estimation/instant_sampler/common.cpp
    src/predicate_transfer/cardinality_estimation/instant_sampler/native.cpp
    src/predicate_transfer/cardinality_estimation/instant_sampler/parquet.cpp)

set(EXTENSION_SOURCES
    src/bloom_extension.cpp
    src/predicate_transfer/cardinality_estimation/cardinality_estimator.cpp
    ${INSTANT_SAMPLER_SOURCES}
    src/predicate_transfer/cardinality_estimation/prepared_sampler.cpp
    src/predicate_transfer/cardinality_estimation/sampling_estimator/sampling_estimator.cpp
    src/predicate_transfer/cardinality_estimation/sampling_estimator/table_sample_manager.cpp
    src/predicate_transfer/cardinality_estimation/sampling_estimator/filter_profiler.cpp
    src/predicate_transfer/filter/bitmap_filter.cpp
    src/predicate_transfer/filter/bloom_filter.cpp
    src/predicate_transfer/filter/table_filter.cpp
    src/predicate_transfer/cte_filter_pushdown.cpp
    src/predicate_transfer/join_graph/filter_target.cpp
    src/predicate_transfer/materialized_cte_lifter.cpp
    src/predicate_transfer/outer_join_preaggregation.cpp
    src/predicate_transfer/bound_plan_rewriter.cpp
    src/predicate_transfer/count_domain.cpp
    src/predicate_transfer/grouped_order_optimizer.cpp
    src/predicate_transfer/post_transfer_join_optimizer.cpp
    src/predicate_transfer/predicate_transfer_optimizer.cpp
    src/predicate_transfer/bloom_log.cpp
    src/predicate_transfer/rpt_result_collector.cpp
    src/predicate_transfer/table_operator_manager.cpp
    src/predicate_transfer/table_scanner/filter_set.cpp
    src/predicate_transfer/table_scanner/index_scan.cpp
    src/predicate_transfer/table_scanner/materialize.cpp
    src/predicate_transfer/table_scanner/runtime_memory_scan.cpp
    src/predicate_transfer/table_scanner/table_scanner.cpp
    src/predicate_transfer/transfer_plan/base_graph_manager.cpp
    src/predicate_transfer/transfer_plan/dag.cpp
    src/predicate_transfer/transfer_plan/excitation_graph/equality_domain_tracker.cpp
    src/predicate_transfer/transfer_plan/excitation_graph/flooding.cpp
    src/predicate_transfer/transfer_plan/excitation_graph/format.cpp
    src/predicate_transfer/transfer_plan/excitation_graph/materialize.cpp
    src/predicate_transfer/transfer_plan/excitation_graph/working_set.cpp
    src/predicate_transfer/transfer_plan/lineage_tracker.cpp
    src/predicate_transfer/transfer_plan/lineage_expression.cpp
    src/predicate_transfer/transfer_plan/rpt_filter_cache.cpp
    src/predicate_transfer/transfer_plan/transfer_executor.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
