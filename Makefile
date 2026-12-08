PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# DuckDB 2.0 no longer derives release versions from Git tags.
OVERRIDE_GIT_DESCRIBE := v2.0.1
EXT_FLAGS += -DLINK_CORE_EXTENSIONS=ON

EXT_NAME=bloom
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

include extension-ci-tools/makefiles/duckdb_extension.Makefile

# Threaded DuckDB-Wasm uses the same exception ABI as wasm_eh.
# Keep older extension-ci-tools Makefiles compatible until the upstream fix lands.
WASM_COMPILE_TIME_EH_FLAGS = $(WASM_CXX_EH_FLAGS)
wasm_threads: EXT_FLAGS += -DUSE_WASM_THREADS=ON
