duckdb_extension_load(duckice
  SOURCE_DIR "${CMAKE_CURRENT_LIST_DIR}"
  INCLUDE_DIR "${CMAKE_CURRENT_LIST_DIR}/src/include"
  TEST_DIR "${CMAKE_CURRENT_LIST_DIR}/test/community"
  EXTENSION_VERSION "0.4.5"
  LOAD_TESTS)
if(COMMAND duckdb_extension_statically_link)
  duckdb_extension_statically_link(duckice)
endif()
