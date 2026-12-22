PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Extension CI tools contract (used by duckdb/community-extensions and local builds)
EXT_NAME=duckice
EXT_CONFIG=$(PROJ_DIR)extension_config.cmake
DUCKDB_SRCDIR := $(PROJ_DIR)duckdb/
OVERRIDE_GIT_DESCRIBE ?= $(if $(filter v%,$(DUCKDB_GIT_VERSION)),$(DUCKDB_GIT_VERSION))
EXT_FLAGS ?= -DBUILD_UNITTESTS=TRUE -DBUILD_SHELL=$(if $(filter 0,$(BUILD_SHELL)),FALSE,TRUE) -DNATIVE_ARCH=FALSE

include $(PROJ_DIR)extension-ci-tools/makefiles/duckdb_extension.Makefile

# Override quoted defaults assigned by duckdb_extension.Makefile.
TEST_PATH := test/unittest
TESTS_BASE_DIRECTORY := test/community/

# DuckIce build and integration-test variables
BUILD_DIR ?= build/release
CARGO_TARGET_DIR ?= target
RUST_TARGET ?= $(shell rustc -vV 2>/dev/null | sed -n 's/^host: //p')
TEST_TMPDIR ?= $(BUILD_DIR)/test_tmp
BUILD_TYPE ?= Release
EXTENSION_NAME ?= $(EXT_NAME)
EXTENSION_PATH ?= $(BUILD_DIR)/extension/$(EXTENSION_NAME)/$(EXTENSION_NAME).duckdb_extension
TEST_BUILD_DIR ?= build/test
TEST_EXTENSION_PATH ?= $(TEST_BUILD_DIR)/duckdb/extension/$(EXTENSION_NAME)/$(EXTENSION_NAME).duckdb_extension
TEST_CMAKE_FLAGS ?=

PYTHON ?= python3
DUCKDB ?= duckdb
CARGO ?= cargo
CMAKE ?= cmake
TEST_FLAGS ?=

.PHONY: test-build test-offline test-online help

test-build:
	@mkdir -p $(TEST_BUILD_DIR)
	$(CMAKE) -S . -B $(TEST_BUILD_DIR) -DCMAKE_BUILD_TYPE=$(BUILD_TYPE) \
		-DCARGO_TARGET_DIR=$(abspath $(CARGO_TARGET_DIR)) \
		-DDUCKICE_RUST_TARGET=$(RUST_TARGET) \
		-DDUCKICE_TESTING=ON \
		-DBUILD_UNITTESTS=OFF -DBUILD_SHELL=OFF \
		$(TEST_CMAKE_FLAGS)
	$(CMAKE) --build $(TEST_BUILD_DIR) --config $(BUILD_TYPE) --target duckice_loadable_extension --parallel 4
	@if [ ! -f $(TEST_EXTENSION_PATH) ]; then \
		echo "[ERROR] Test extension artifact was not generated at: $(TEST_EXTENSION_PATH)" >&2; \
		exit 1; \
	fi
	@echo "DuckIce test extension built successfully: $(TEST_EXTENSION_PATH)"

test-offline:
	@test -f $(TEST_EXTENSION_PATH) || $(MAKE) --no-print-directory test-build
	$(PYTHON) test/integration/run.py --mode offline \
		--build-dir $(BUILD_DIR) \
		--cargo-target-dir $(CARGO_TARGET_DIR) \
		--temp-dir $(TEST_TMPDIR) \
		--extension $(EXTENSION_PATH) \
		--test-extension $(TEST_EXTENSION_PATH) \
		--duckdb-bin $(DUCKDB) \
		$(TEST_FLAGS)

test-online:
	$(PYTHON) test/integration/run.py --mode online \
		--build-dir $(BUILD_DIR) \
		--cargo-target-dir $(CARGO_TARGET_DIR) \
		--temp-dir $(TEST_TMPDIR) \
		--extension $(EXTENSION_PATH) \
		--duckdb-bin $(DUCKDB) \
		$(TEST_FLAGS)

help:
	@echo "DuckIce Build and Test Automation"
	@echo "================================="
	@echo "Targets:"
	@echo "  make release       - Build release extension via extension-ci-tools ($(EXTENSION_PATH))"
	@echo "  make test_release  - Run community offline SQLLogicTest (test/community/smoke.test)"
	@echo "  make test-build    - Build test-only extension with M0 probes ($(TEST_EXTENSION_PATH))"
	@echo "  make test-offline  - Run offline integration and SQLLogicTests (builds test extension if needed)"
	@echo "  make test-online   - Run online integration benchmarks against public data"
	@echo "  make clean         - Clean build outputs (from extension-ci-tools)"
	@echo "  make help          - Display this help message"
