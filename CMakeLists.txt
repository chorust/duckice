cmake_minimum_required(VERSION 3.5...3.29)

project(duckice LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# T012: test builds register the M0 probes (duckice_test_https / duckice_test_geos)
# and compile the Rust staticlib with its `test-probes` feature. Release builds
# never do; `make release` leaves this OFF.
option(DUCKICE_TESTING "Build the test-only probes into the extension" OFF)
option(DUCKICE_SHARE_CARGO_TARGET_DIR
       "Reuse CARGO_TARGET_DIR when DUCKICE_TESTING is ON (caller must preserve any release binary first)"
       OFF)
set(DUCKICE_RUST_TARGET "" CACHE STRING "Rust target triple for duckice-ffi (empty = auto-detect)")

if(CMAKE_CURRENT_BINARY_DIR STREQUAL CMAKE_BINARY_DIR)
  # Standalone top-level build (used by `make test-build`). DuckDB later
  # re-enters this file as the extension subdirectory; the distinct binary
  # directory separates that pass from the top-level build.
  if(UNIX AND NOT APPLE AND NOT DEFINED EXTENSION_STATIC_BUILD)
    set(EXTENSION_STATIC_BUILD ON CACHE BOOL "Build loadable extensions with DuckDB statically linked")
  endif()
  if(NOT DEFINED DUCKDB_OPTIMIZATION_PROFILE)
    set(DUCKDB_OPTIMIZATION_PROFILE "NONE" CACHE STRING "DuckDB architecture optimization profile")
  endif()
  set(DUCKDB_EXTENSION_CONFIGS "${CMAKE_CURRENT_SOURCE_DIR}/extension_config.cmake")
  if(NOT DEFINED DUCKDB_SOURCE_DIR)
    set(DUCKDB_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/duckdb" CACHE PATH "DuckDB source tree")
  endif()
  add_subdirectory("${DUCKDB_SOURCE_DIR}" duckdb)
else()
  find_package(Threads REQUIRED)
  find_program(DUCKICE_CARGO_EXECUTABLE cargo)
  if(NOT DUCKICE_CARGO_EXECUTABLE)
    message(FATAL_ERROR "cargo is required to build the duckice-ffi static library")
  endif()

  set(_duckice_rust_target "${DUCKICE_RUST_TARGET}")
  if(_duckice_rust_target STREQUAL "" AND DEFINED Rust_CARGO_TARGET AND NOT Rust_CARGO_TARGET STREQUAL "")
    set(_duckice_rust_target "${Rust_CARGO_TARGET}")
  endif()
  if(_duckice_rust_target STREQUAL "")
    set(_duckice_platform "${DUCKDB_PLATFORM}")
    if(_duckice_platform STREQUAL "" AND DEFINED DUCKDB_EXPLICIT_PLATFORM)
      set(_duckice_platform "${DUCKDB_EXPLICIT_PLATFORM}")
    endif()
    if(_duckice_platform STREQUAL "linux_amd64")
      set(_duckice_rust_target "x86_64-unknown-linux-gnu")
    elseif(_duckice_platform STREQUAL "linux_arm64")
      set(_duckice_rust_target "aarch64-unknown-linux-gnu")
    elseif(_duckice_platform STREQUAL "osx_amd64")
      set(_duckice_rust_target "x86_64-apple-darwin")
    elseif(_duckice_platform STREQUAL "osx_arm64")
      set(_duckice_rust_target "aarch64-apple-darwin")
    elseif(APPLE)
      if("${OSX_BUILD_ARCH}" STREQUAL "x86_64" OR "${CMAKE_OSX_ARCHITECTURES}" STREQUAL "x86_64")
        set(_duckice_rust_target "x86_64-apple-darwin")
      elseif("${OSX_BUILD_ARCH}" STREQUAL "arm64" OR "${CMAKE_OSX_ARCHITECTURES}" STREQUAL "arm64")
        set(_duckice_rust_target "aarch64-apple-darwin")
      elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "^(arm64|aarch64)$")
        set(_duckice_rust_target "aarch64-apple-darwin")
      elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64)$")
        set(_duckice_rust_target "x86_64-apple-darwin")
      endif()
    elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux")
      if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(arm64|aarch64)$")
        set(_duckice_rust_target "aarch64-unknown-linux-gnu")
      elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64)$")
        set(_duckice_rust_target "x86_64-unknown-linux-gnu")
      endif()
    endif()
  endif()
  if(_duckice_rust_target STREQUAL "")
    message(FATAL_ERROR
      "Could not determine Rust target for duckice-ffi "
      "(DUCKDB_PLATFORM='${DUCKDB_PLATFORM}', DUCKDB_EXPLICIT_PLATFORM='${DUCKDB_EXPLICIT_PLATFORM}', "
      "OSX_BUILD_ARCH='${OSX_BUILD_ARCH}', CMAKE_SYSTEM_NAME='${CMAKE_SYSTEM_NAME}', "
      "CMAKE_SYSTEM_PROCESSOR='${CMAKE_SYSTEM_PROCESSOR}'). Set -DDUCKICE_RUST_TARGET=<triple>.")
  endif()
  message(STATUS "DuckIce Rust target: ${_duckice_rust_target}")

  if(DEFINED CARGO_TARGET_DIR AND NOT CARGO_TARGET_DIR STREQUAL "")
    get_filename_component(DUCKICE_CARGO_TARGET_DIR "${CARGO_TARGET_DIR}" ABSOLUTE
                           BASE_DIR "${CMAKE_BINARY_DIR}")
  else()
    set(DUCKICE_CARGO_TARGET_DIR "${CMAKE_BINARY_DIR}/cargo-target")
  endif()
  set(DUCKICE_CARGO_ARCHIVE
      "${DUCKICE_CARGO_TARGET_DIR}/${_duckice_rust_target}/release/libduckice_ffi.a")
  set(DUCKICE_RUST_STATIC_LIBRARY "${DUCKICE_CARGO_ARCHIVE}")
  set(DUCKICE_CARGO_OUTPUT_DIR "${DUCKICE_CARGO_TARGET_DIR}")
  set(DUCKICE_RUST_COPY_COMMAND)
  # Give the test build its own Cargo target directory so toggling
  # DUCKICE_TESTING never clobbers the release archive unless opted in.
  if(DUCKICE_TESTING)
    set(DUCKICE_CARGO_FEATURES "--features" "test-probes")
    if(DUCKICE_SHARE_CARGO_TARGET_DIR)
      set(DUCKICE_RUST_STATIC_LIBRARY
          "${CMAKE_CURRENT_BINARY_DIR}/libduckice_ffi_test.a")
      set(DUCKICE_RUST_COPY_COMMAND
          COMMAND "${CMAKE_COMMAND}" -E copy
                  "${DUCKICE_CARGO_ARCHIVE}"
                  "${DUCKICE_RUST_STATIC_LIBRARY}"
          COMMAND "${CMAKE_COMMAND}" -E rm -f
                  "${DUCKICE_CARGO_ARCHIVE}")
    else()
      set(DUCKICE_CARGO_OUTPUT_DIR "${DUCKICE_CARGO_TARGET_DIR}-test")
      set(DUCKICE_CARGO_ARCHIVE
          "${DUCKICE_CARGO_OUTPUT_DIR}/${_duckice_rust_target}/release/libduckice_ffi.a")
      set(DUCKICE_RUST_STATIC_LIBRARY "${DUCKICE_CARGO_ARCHIVE}")
    endif()
  else()
    set(DUCKICE_CARGO_FEATURES)
  endif()

  set(DUCKICE_CARGO_ENV "CARGO_TARGET_DIR=${DUCKICE_CARGO_OUTPUT_DIR}")
  if(APPLE AND DEFINED CMAKE_OSX_DEPLOYMENT_TARGET AND NOT CMAKE_OSX_DEPLOYMENT_TARGET STREQUAL "")
    list(APPEND DUCKICE_CARGO_ENV "MACOSX_DEPLOYMENT_TARGET=${CMAKE_OSX_DEPLOYMENT_TARGET}")
  endif()

  file(GLOB_RECURSE DUCKICE_RUST_SOURCES CONFIGURE_DEPENDS
       "${CMAKE_CURRENT_SOURCE_DIR}/crates/duckice-core/src/*.rs"
       "${CMAKE_CURRENT_SOURCE_DIR}/crates/duckice-ffi/src/*.rs")

  add_custom_command(
    OUTPUT "${DUCKICE_RUST_STATIC_LIBRARY}"
    COMMAND "${CMAKE_COMMAND}" -E env
            ${DUCKICE_CARGO_ENV}
            "${DUCKICE_CARGO_EXECUTABLE}" build
            --manifest-path "${CMAKE_CURRENT_SOURCE_DIR}/Cargo.toml"
            --package duckice-ffi
            --release
            --locked
            ${DUCKICE_CARGO_FEATURES}
            --target "${_duckice_rust_target}"
    ${DUCKICE_RUST_COPY_COMMAND}
    DEPENDS
      "${CMAKE_CURRENT_SOURCE_DIR}/Cargo.toml"
      "${CMAKE_CURRENT_SOURCE_DIR}/Cargo.lock"
      "${CMAKE_CURRENT_SOURCE_DIR}/rust-toolchain.toml"
      "${CMAKE_CURRENT_SOURCE_DIR}/crates/duckice-core/Cargo.toml"
      "${CMAKE_CURRENT_SOURCE_DIR}/crates/duckice-ffi/Cargo.toml"
      ${DUCKICE_RUST_SOURCES}
    WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}"
    COMMENT "Building duckice-ffi Rust static library (${_duckice_rust_target})"
    VERBATIM)
  add_custom_target(duckice_rust_build DEPENDS "${DUCKICE_RUST_STATIC_LIBRARY}")

  set(DUCKICE_RUST_SYSTEM_LIBS Threads::Threads)
  if(APPLE)
    find_library(DUCKICE_COREFOUNDATION_FRAMEWORK CoreFoundation REQUIRED)
    find_library(DUCKICE_SECURITY_FRAMEWORK Security REQUIRED)
    find_library(DUCKICE_SYSTEMCONFIG_FRAMEWORK SystemConfiguration REQUIRED)
    list(APPEND DUCKICE_RUST_SYSTEM_LIBS
         "${DUCKICE_COREFOUNDATION_FRAMEWORK}"
         "${DUCKICE_SECURITY_FRAMEWORK}"
         "${DUCKICE_SYSTEMCONFIG_FRAMEWORK}")
  elseif(UNIX)
    if(CMAKE_DL_LIBS)
      list(APPEND DUCKICE_RUST_SYSTEM_LIBS ${CMAKE_DL_LIBS})
    endif()
    list(APPEND DUCKICE_RUST_SYSTEM_LIBS m)
  endif()

  add_library(duckice_rust_ffi STATIC IMPORTED GLOBAL)
  set_target_properties(duckice_rust_ffi PROPERTIES
                        IMPORTED_LOCATION "${DUCKICE_RUST_STATIC_LIBRARY}"
                        INTERFACE_LINK_LIBRARIES "${DUCKICE_RUST_SYSTEM_LIBS}")

  include_directories("${CMAKE_CURRENT_SOURCE_DIR}/src/include")
  set(DUCKICE_SOURCES src/duckice_extension.cpp src/scan.cpp src/host_runtime.cpp)
  build_static_extension(duckice ${DUCKICE_SOURCES})
  build_loadable_extension(duckice "" ${DUCKICE_SOURCES})

  foreach(_duckice_target duckice_extension duckice_loadable_extension)
    add_dependencies(${_duckice_target} duckice_rust_build)
    target_compile_features(${_duckice_target} PRIVATE cxx_std_17)
    if(DUCKDB_MAJOR_VERSION GREATER_EQUAL 2)
      target_compile_definitions(${_duckice_target} PRIVATE DUCKICE_DUCKDB_V2=1)
    endif()
    if(DUCKICE_TESTING)
      target_compile_definitions(${_duckice_target} PRIVATE DUCKICE_TESTING=1)
    endif()
    target_link_libraries(${_duckice_target} duckice_rust_ffi)
  endforeach()

  # T014: restrict the loadable extension's exported dynamic symbols to its
  # DuckDB entry point so bundled GEOS and libstdc++ template instantiations
  # never collide with Spatial or the host.
  if(UNIX AND NOT APPLE)
    set(DUCKICE_EXPORT_SCRIPT "${CMAKE_CURRENT_BINARY_DIR}/duckice_export.map")
    file(WRITE "${DUCKICE_EXPORT_SCRIPT}"
         "{ global: duckice_duckdb_cpp_init; local: *; };\n")
    target_link_options(duckice_loadable_extension PRIVATE
                        "-Wl,--version-script=${DUCKICE_EXPORT_SCRIPT}")
  elseif(APPLE)
    target_link_options(duckice_loadable_extension PRIVATE
                        "-Wl,-exported_symbol,_duckice_duckdb_cpp_init")
  endif()

  install(
    TARGETS duckice_extension
    EXPORT "${DUCKDB_EXPORT_SET}"
    LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
    ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
endif()
