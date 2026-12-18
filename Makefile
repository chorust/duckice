# DuckIce Makefile
# Speckit Task T004: Build and test entry points

# Build and target directories (support independent overrides)
BUILD_DIR ?= build/release
CARGO_TARGET_DIR ?= target
RUST_TARGET ?= aarch64-unknown-linux-gnu
TEST_TMPDIR ?= $(BUILD_DIR)/test_tmp

# Build configuration and extension artifact
BUILD_TYPE ?= Release
EXTENSION_NAME ?= duckice
EXTENSION_PATH ?= $(BUILD_DIR)/$(EXTENSION_NAME).duckdb_extension
# T012: separate build tree for the test-only extension (probes enabled)
TEST_BUILD_DIR ?= build/test
TEST_EXTENSION_PATH ?= $(TEST_BUILD_DIR)/$(EXTENSION_NAME).duckdb_extension

# Toolchain executables
PYTHON ?= python3
DUCKDB ?= duckdb
CARGO ?= cargo
CMAKE ?= cmake

# Additional test flags forwarded to test/integration/run.py
TEST_FLAGS ?=

.PHONY: all release test-build test-offline test-online clean help

all: release

release:
	@mkdir -p $(BUILD_DIR)
	@if [ ! -f CMakeLists.txt ] || [ ! -f Cargo.toml ]; then \
		echo "[ERROR] Build manifests missing: CMakeLists.txt and Cargo.toml not found." >&2; \
		echo "        Tasks T001-T003 setup is required to build $(EXTENSION_PATH)." >&2; \
		echo "        Default artifact destination: $(EXTENSION_PATH)" >&2; \
		exit 1; \
	fi
	$(CARGO) build --release --locked --target $(RUST_TARGET) --target-dir $(CARGO_TARGET_DIR)
	$(CMAKE) -B $(BUILD_DIR) -DCMAKE_BUILD_TYPE=$(BUILD_TYPE) -DCARGO_TARGET_DIR=$(abspath $(CARGO_TARGET_DIR)) -DDUCKICE_RUST_TARGET=$(RUST_TARGET)
	$(CMAKE) --build $(BUILD_DIR) --config $(BUILD_TYPE) --target duckice_loadable_extension --parallel 4
	@if [ -f $(BUILD_DIR)/extension/$(EXTENSION_NAME)/$(EXTENSION_NAME).duckdb_extension ] && [ ! -f $(EXTENSION_PATH) ]; then \
		cp $(BUILD_DIR)/extension/$(EXTENSION_NAME)/$(EXTENSION_NAME).duckdb_extension $(EXTENSION_PATH); \
	fi
	@if [ ! -f $(EXTENSION_PATH) ]; then \
		echo "[ERROR] Expected extension artifact was not generated at: $(EXTENSION_PATH)" >&2; \
		exit 1; \
	fi
	@echo "DuckIce extension built successfully: $(EXTENSION_PATH)"

test-build:
	@mkdir -p $(TEST_BUILD_DIR)
	$(CMAKE) -B $(TEST_BUILD_DIR) -DCMAKE_BUILD_TYPE=$(BUILD_TYPE) -DCARGO_TARGET_DIR=$(abspath $(CARGO_TARGET_DIR)) -DDUCKICE_RUST_TARGET=$(RUST_TARGET) -DDUCKICE_TESTING=ON
	$(CMAKE) --build $(TEST_BUILD_DIR) --config $(BUILD_TYPE) --target duckice_loadable_extension --parallel 4
	@if [ -f $(TEST_BUILD_DIR)/extension/$(EXTENSION_NAME)/$(EXTENSION_NAME).duckdb_extension ] && [ ! -f $(TEST_EXTENSION_PATH) ]; then \
		cp $(TEST_BUILD_DIR)/extension/$(EXTENSION_NAME)/$(EXTENSION_NAME).duckdb_extension $(TEST_EXTENSION_PATH); \
	fi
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

clean:
	rm -rf $(BUILD_DIR)
	rm -rf $(TEST_BUILD_DIR)
	rm -rf $(TEST_TMPDIR)

help:
	@echo "DuckIce Build and Test Automation"
	@echo "================================="
	@echo "Targets:"
	@echo "  make release       - Build release extension artifact ($(EXTENSION_PATH))"
	@echo "  make test-build    - Build test-only extension with M0 probes ($(TEST_EXTENSION_PATH))"
	@echo "  make test-offline  - Run offline integration and SQLLogicTests (builds test extension if needed)"
	@echo "  make test-online   - Run online integration benchmarks against public data"
	@echo "  make clean         - Clean build directory and test temporary files"
	@echo "  make help          - Display this help message"
	@echo ""
	@echo "Configurable Variables:"
	@echo "  BUILD_DIR          - Build artifact directory (default: $(BUILD_DIR))"
	@echo "  CARGO_TARGET_DIR   - Cargo target directory (default: $(CARGO_TARGET_DIR))"
	@echo "  RUST_TARGET        - Rust compilation target (default: $(RUST_TARGET))"
	@echo "  TEST_TMPDIR        - Test temporary directory (default: $(TEST_TMPDIR))"
	@echo "  EXTENSION_PATH     - Extension artifact path (default: $(EXTENSION_PATH))"
	@echo "  TEST_EXTENSION_PATH - Test extension artifact path (default: $(TEST_EXTENSION_PATH))"
	@echo "  BUILD_TYPE         - CMake build type (default: $(BUILD_TYPE))"
	@echo "  PYTHON             - Python executable (default: $(PYTHON))"
	@echo "  DUCKDB             - DuckDB CLI executable (default: $(DUCKDB))"
	@echo "  CARGO              - Cargo executable (default: $(CARGO))"
	@echo "  CMAKE              - CMake executable (default: $(CMAKE))"
	@echo "  TEST_FLAGS         - Extra arguments passed to test/integration/run.py"
