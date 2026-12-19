# DuckDB 2.0 links only extensions that are explicitly opted in.
set(DUCKICE_LINK_OPTIONS)
if(DUCKDB_MAJOR_VERSION LESS 2)
  set(DUCKICE_LINK_OPTIONS DONT_LINK)
endif()

duckdb_extension_load(duckice
  ${DUCKICE_LINK_OPTIONS}
  SOURCE_DIR "${CMAKE_CURRENT_LIST_DIR}"
  INCLUDE_DIR "${CMAKE_CURRENT_LIST_DIR}/src/include"
  EXTENSION_VERSION "0.0.0")
