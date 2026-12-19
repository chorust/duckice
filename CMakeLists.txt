cmake_minimum_required(VERSION 3.5...3.29)

project(duckice LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Linux loadable extensions must contain DuckDB's static library. This is also
# the upstream extension build default, but keep it explicit for this target.
set(EXTENSION_STATIC_BUILD ON CACHE BOOL "Build loadable extensions with DuckDB statically linked" FORCE)
set(DUCKDB_EXPLICIT_PLATFORM "linux_arm64" CACHE STRING "DuckDB extension platform")
# DuckDB 2.0's architecture pass walks source directories. In this build the
# extension re-enters this directory, so use the compiler's platform baseline.
set(DUCKDB_OPTIMIZATION_PROFILE "NONE" CACHE STRING "DuckDB architecture optimization profile")
set(DUCKICE_RUST_TARGET "aarch64-unknown-linux-gnu" CACHE STRING "Rust target for duckice-ffi")
# T012: test builds register the M0 probes (duckice_test_https / duckice_test_geos)
# and compile the Rust staticlib with its `test-probes` feature. Release builds
# never do; `make release` leaves this OFF.
option(DUCKICE_TESTING "Build the test-only probes into the extension" OFF)

if(CMAKE_CURRENT_BINARY_DIR STREQUAL CMAKE_BINARY_DIR)
  # DuckDB later re-enters this file as the extension subdirectory. The
  # distinct binary directory separates that pass from the top-level build.
  set(DUCKDB_EXTENSION_CONFIGS "${CMAKE_CURRENT_SOURCE_DIR}/extension_config.cmake")
  if(NOT DEFINED DUCKDB_SOURCE_DIR)
    set(DUCKDB_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/duckdb" CACHE PATH "DuckDB source tree")
  endif()
  add_subdirectory("${DUCKDB_SOURCE_DIR}" duckdb)
else()
  find_program(DUCKICE_CARGO_EXECUTABLE cargo)
  if(NOT DUCKICE_CARGO_EXECUTABLE)
    message(FATAL_ERROR "cargo is required to build the duckice-ffi static library")
  endif()

  if(DEFINED CARGO_TARGET_DIR AND NOT CARGO_TARGET_DIR STREQUAL "")
    get_filename_component(DUCKICE_CARGO_TARGET_DIR "${CARGO_TARGET_DIR}" ABSOLUTE
                           BASE_DIR "${CMAKE_BINARY_DIR}")
  else()
    set(DUCKICE_CARGO_TARGET_DIR "${CMAKE_BINARY_DIR}/cargo-target")
  endif()
  set(DUCKICE_RUST_STATIC_LIBRARY
      "${DUCKICE_CARGO_TARGET_DIR}/${DUCKICE_RUST_TARGET}/release/libduckice_ffi.a")
  set(DUCKICE_CARGO_OUTPUT_DIR "${DUCKICE_CARGO_TARGET_DIR}")
  # The release and test builds share one output path in the Cargo target
  # directory, so switching DUCKICE_TESTING must rebuild the static library.
  # Give the test build its own Cargo target directory to avoid clobbering
  # the release archive (the artifacts differ only by the `test-probes`
  # feature, but Cargo's fingerprint does not see the CMake option).
  if(DUCKICE_TESTING)
    set(DUCKICE_CARGO_FEATURES "--features" "test-probes")
    set(DUCKICE_RUST_STATIC_LIBRARY
        "${DUCKICE_CARGO_TARGET_DIR}-test/${DUCKICE_RUST_TARGET}/release/libduckice_ffi.a")
    set(DUCKICE_CARGO_OUTPUT_DIR "${DUCKICE_CARGO_TARGET_DIR}-test")
  else()
    set(DUCKICE_CARGO_FEATURES)
  endif()
  file(GLOB_RECURSE DUCKICE_RUST_SOURCES CONFIGURE_DEPENDS
       "${CMAKE_CURRENT_SOURCE_DIR}/crates/duckice-core/src/*.rs"
       "${CMAKE_CURRENT_SOURCE_DIR}/crates/duckice-ffi/src/*.rs")

  add_custom_command(
    OUTPUT "${DUCKICE_RUST_STATIC_LIBRARY}"
    COMMAND "${CMAKE_COMMAND}" -E env
            "CARGO_TARGET_DIR=${DUCKICE_CARGO_OUTPUT_DIR}"
            "${DUCKICE_CARGO_EXECUTABLE}" build
            --manifest-path "${CMAKE_CURRENT_SOURCE_DIR}/Cargo.toml"
            --package duckice-ffi
            --release
            --locked
            ${DUCKICE_CARGO_FEATURES}
            --target "${DUCKICE_RUST_TARGET}"
    DEPENDS
      "${CMAKE_CURRENT_SOURCE_DIR}/Cargo.toml"
      "${CMAKE_CURRENT_SOURCE_DIR}/Cargo.lock"
      "${CMAKE_CURRENT_SOURCE_DIR}/rust-toolchain.toml"
      "${CMAKE_CURRENT_SOURCE_DIR}/crates/duckice-core/Cargo.toml"
      "${CMAKE_CURRENT_SOURCE_DIR}/crates/duckice-ffi/Cargo.toml"
      ${DUCKICE_RUST_SOURCES}
    WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}"
    COMMENT "Building duckice-ffi Rust static library"
    VERBATIM)
  add_custom_target(duckice_rust_build DEPENDS "${DUCKICE_RUST_STATIC_LIBRARY}")

  include_directories("${CMAKE_CURRENT_SOURCE_DIR}/src/include")
  build_loadable_extension(duckice "" src/duckice_extension.cpp src/scan.cpp src/host_runtime.cpp)
  add_dependencies(duckice_loadable_extension duckice_rust_build)
  target_compile_features(duckice_loadable_extension PRIVATE cxx_std_17)
  if(DUCKDB_MAJOR_VERSION GREATER_EQUAL 2)
    target_compile_definitions(duckice_loadable_extension PRIVATE DUCKICE_DUCKDB_V2=1)
  endif()
  if(DUCKICE_TESTING)
    target_compile_definitions(duckice_loadable_extension PRIVATE DUCKICE_TESTING=1)
  endif()
  # T014: the extension must export exactly one symbol, its DuckDB entry point.
  # DuckDB's helper already compiles with hidden visibility and links with
  # --gc-sections/--exclude-libs, but libstdc++ template instantiations that are
  # emitted as weak definitions from our own objects (std::pair/std::vector/
  # shared_ptr internals) still leak into the dynamic table. A version script
  # restricts the exported dynamic symbols to the entry point on GNU ld.
  if(UNIX AND NOT APPLE)
    set(DUCKICE_EXPORT_SCRIPT "${CMAKE_CURRENT_BINARY_DIR}/duckice_export.map")
    file(WRITE "${DUCKICE_EXPORT_SCRIPT}"
         "{ global: duckice_duckdb_cpp_init; local: *; };\n")
    target_link_options(duckice_loadable_extension PRIVATE
                        "-Wl,--version-script=${DUCKICE_EXPORT_SCRIPT}")
    target_link_libraries(duckice_loadable_extension
                          "${DUCKICE_RUST_STATIC_LIBRARY}" Threads::Threads)
  else()
    target_link_libraries(duckice_loadable_extension
                          "${DUCKICE_RUST_STATIC_LIBRARY}" Threads::Threads)
  endif()
  if(CMAKE_DL_LIBS)
    target_link_libraries(duckice_loadable_extension ${CMAKE_DL_LIBS})
  endif()
  if(UNIX AND NOT APPLE)
    target_link_libraries(duckice_loadable_extension m)
  endif()

  # DuckDB's helper appends the platform, DuckDB ABI version and extension
  # version metadata after linking. Place its loadable artifact at the project
  # build root (for example build/release/duckice.duckdb_extension).
  set_target_properties(duckice_loadable_extension PROPERTIES
                        LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}"
                        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}")
endif()
