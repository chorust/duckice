#ifndef DUCKICE_FFI_H
#define DUCKICE_FFI_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct DuckIceRuntime DuckIceRuntime;
typedef struct DuckIceScan DuckIceScan;

typedef struct DuckIceBytes {
    const uint8_t *ptr;
    uint64_t len;
} DuckIceBytes;

typedef struct DuckIceRegion {
    DuckIceBytes id;
    DuckIceBytes wkb;
} DuckIceRegion;

typedef struct DuckIcePoint {
    DuckIceBytes id;
    double latitude;
    double longitude;
} DuckIcePoint;

typedef struct DuckIceRequest {
    uint32_t abi;
    uint32_t size;
    uint32_t op;
    uint32_t flags;
    DuckIceBytes source;
    DuckIceBytes catalog_url;
    DuckIceBytes snapshot_id;
    DuckIceBytes variable;
    const DuckIceBytes *variables;
    uint64_t variable_count;
    int64_t init_us;
    int64_t min_sec;
    int64_t max_sec;
    double xy[4];
    const DuckIceRegion *regions;
    uint64_t region_count;
    const DuckIcePoint *points;
    uint64_t point_count;
    DuckIceBytes statistic; /* {NULL, 0} when omitted */
    uint64_t execution_timeout_sec; /* 0 uses the 300 s default */
    uint64_t projected_var_mask; /* valid when DUCKICE_FLAG_PROJECTED_VARS is set */
    const DuckIceBytes *statistics; /* reserved for multi-statistic reads */
    uint64_t statistic_count;
    uint64_t meta_cache_bytes; /* 0 disables in-memory meta cache */
    DuckIceBytes cache_dir; /* {NULL, 0} disables local tile cache */
    uint64_t cache_max_bytes; /* 0 disables local tile cache */
    uint64_t max_in_flight_requests; /* valid when DUCKICE_FLAG_REQUEST_OPTIONS is set (1..=64) */
    uint64_t request_timeout_sec; /* valid when DUCKICE_FLAG_REQUEST_OPTIONS is set (1..=86400) */
    uint64_t request_max_retries; /* valid when DUCKICE_FLAG_REQUEST_OPTIONS is set (0..=10) */
} DuckIceRequest;

typedef struct DuckIceColumn {
    uint32_t kind;
    uint32_t flags;
    uint64_t count;
    const uint8_t *validity;
    const uint8_t *data;
    uint64_t data_bytes;
    const uint64_t *offsets;
    const struct DuckIceColumn *child;
} DuckIceColumn;

typedef struct DuckIceBatch {
    uint64_t rows;
    uint64_t column_count;
    const DuckIceColumn *columns;
} DuckIceBatch;

typedef struct DuckIceError {
    uint32_t code;
    uint32_t reserved;
    DuckIceBytes message;
} DuckIceError;

typedef struct DuckIceCacheStats {
    uint64_t entries;
    uint64_t bytes;
    uint64_t max_bytes;
    uint64_t hits;
    uint64_t misses;
    uint64_t evictions;
} DuckIceCacheStats;

typedef struct DuckIceRuntimeStats {
    uint64_t peak_in_flight_requests;
    uint64_t request_timeout_count;
    uint64_t request_retry_count;
    uint64_t max_request_duration_ms;
    uint64_t decode_wait_ms;
    uint64_t network_read_ms;
} DuckIceRuntimeStats;

enum DuckIceAbiVersion {
    DUCKICE_ABI_VERSION = 6,
};

enum DuckIceStatus {
    DUCKICE_STATUS_OK = 0,
    DUCKICE_STATUS_PENDING = 1,
    DUCKICE_STATUS_BATCH = 2,
    DUCKICE_STATUS_END = 3,
    DUCKICE_STATUS_ERROR = 4,
};

enum DuckIceRequestFlags {
    DUCKICE_FLAG_COLLECTION_ID = 1,
    DUCKICE_FLAG_EXPLICIT_SNAPSHOT = 2,
    DUCKICE_FLAG_MATCH_NEAREST = 4,
    DUCKICE_FLAG_WIDE_VARIABLES = 8,
    DUCKICE_FLAG_PROJECTED_VARS = 16,
    DUCKICE_FLAG_REQUEST_OPTIONS = 32,
};

enum DuckIceColumnFlags {
    DUCKICE_COLUMN_FLAG_CONSTANT = 1,
};

enum DuckIceOperation {
    DUCKICE_OP_CATALOG = 1,
    DUCKICE_OP_VARIABLES = 2,
    DUCKICE_OP_POINT = 3,
    DUCKICE_OP_BBOX = 4,
    DUCKICE_OP_REGIONS = 5,
    DUCKICE_OP_POINTS = 6,
#ifdef DUCKICE_TESTING
    DUCKICE_OP_TEST_HTTPS = 100,
    DUCKICE_OP_TEST_GEOS = 101,
#endif
};

enum DuckIceColumnKind {
    DUCKICE_COLUMN_BIGINT = 1,
    DUCKICE_COLUMN_TIMESTAMPTZ = 2,
    DUCKICE_COLUMN_DOUBLE = 3,
    DUCKICE_COLUMN_FLOAT = 4,
    DUCKICE_COLUMN_VARCHAR = 5,
    DUCKICE_COLUMN_VARCHAR_LIST = 6,
};

enum DuckIceErrorCode {
    DUCKICE_ERROR_SOURCE = 1,
    DUCKICE_ERROR_CATALOG = 2,
    DUCKICE_ERROR_ACCESS = 3,
    DUCKICE_ERROR_TRANSPORT = 4,
    DUCKICE_ERROR_SNAPSHOT = 5,
    DUCKICE_ERROR_LAYOUT = 6,
    DUCKICE_ERROR_SELECTION = 7,
    DUCKICE_ERROR_REGION_INPUT = 8,
    DUCKICE_ERROR_RESOURCE = 9,
    DUCKICE_ERROR_CANCELLED = 10,
    DUCKICE_ERROR_INTERNAL = 11,
};

uint32_t duckice_validate_source(DuckIceBytes source, DuckIceBytes catalog);
uint32_t duckice_validate_point_id(DuckIceBytes id);
uint32_t duckice_validate_statistic(DuckIceBytes statistic);
uint32_t duckice_validate_wide_variable_name(DuckIceBytes name);
uint32_t duckice_runtime_create(DuckIceRuntime **out, DuckIceError **err);
void duckice_runtime_destroy(DuckIceRuntime *runtime);
uint32_t duckice_start(
    DuckIceRuntime *runtime,
    const DuckIceRequest *request,
    DuckIceScan **out,
    DuckIceError **err);
uint32_t duckice_next(
    DuckIceScan *scan,
    uint32_t wait_ms,
    const DuckIceBatch **out,
    DuckIceError **err);
void duckice_release_batch(DuckIceScan *scan, const DuckIceBatch *batch);
void duckice_cancel(DuckIceScan *scan);
void duckice_close(DuckIceScan *scan);
void duckice_free_error(DuckIceError *err);
uint32_t duckice_cache_stats(
    DuckIceRuntime *runtime,
    DuckIceBytes cache_dir,
    uint64_t cache_max_bytes,
    uint64_t meta_cache_bytes,
    DuckIceCacheStats *out_meta,
    DuckIceCacheStats *out_tiles,
    DuckIceError **err);
uint32_t duckice_cache_clear(
    DuckIceRuntime *runtime,
    DuckIceBytes cache_dir,
    DuckIceError **err);
uint32_t duckice_runtime_stats(
    DuckIceRuntime *runtime,
    DuckIceRuntimeStats *out_runtime,
    DuckIceRuntimeStats *out_last_query,
    DuckIceError **err);

#ifdef __cplusplus
} /* extern "C" */

static_assert(sizeof(DuckIceBytes) == 16, "DuckIceBytes layout changed");
static_assert(alignof(DuckIceBytes) == 8, "DuckIceBytes alignment changed");
static_assert(sizeof(DuckIceRegion) == 32, "DuckIceRegion layout changed");
static_assert(alignof(DuckIceRegion) == 8, "DuckIceRegion alignment changed");
static_assert(sizeof(DuckIcePoint) == 32, "DuckIcePoint layout changed");
static_assert(alignof(DuckIcePoint) == 8, "DuckIcePoint alignment changed");
static_assert(offsetof(DuckIcePoint, id) == 0, "DuckIcePoint.id offset changed");
static_assert(offsetof(DuckIcePoint, latitude) == 16, "DuckIcePoint.latitude offset changed");
static_assert(offsetof(DuckIcePoint, longitude) == 24, "DuckIcePoint.longitude offset changed");
static_assert(sizeof(DuckIceRequest) == 288, "DuckIceRequest layout changed");
static_assert(alignof(DuckIceRequest) == 8, "DuckIceRequest alignment changed");
static_assert(offsetof(DuckIceRequest, variables) == 80, "DuckIceRequest.variables offset changed");
static_assert(offsetof(DuckIceRequest, init_us) == 96, "DuckIceRequest.init_us offset changed");
static_assert(offsetof(DuckIceRequest, regions) == 152, "DuckIceRequest.regions offset changed");
static_assert(offsetof(DuckIceRequest, points) == 168, "DuckIceRequest.points offset changed");
static_assert(offsetof(DuckIceRequest, statistic) == 184, "DuckIceRequest.statistic offset changed");
static_assert(offsetof(DuckIceRequest, execution_timeout_sec) == 200, "DuckIceRequest.execution_timeout_sec offset changed");
static_assert(offsetof(DuckIceRequest, projected_var_mask) == 208, "DuckIceRequest.projected_var_mask offset changed");
static_assert(offsetof(DuckIceRequest, statistics) == 216, "DuckIceRequest.statistics offset changed");
static_assert(offsetof(DuckIceRequest, statistic_count) == 224, "DuckIceRequest.statistic_count offset changed");
static_assert(offsetof(DuckIceRequest, meta_cache_bytes) == 232, "DuckIceRequest.meta_cache_bytes offset changed");
static_assert(offsetof(DuckIceRequest, cache_dir) == 240, "DuckIceRequest.cache_dir offset changed");
static_assert(offsetof(DuckIceRequest, cache_max_bytes) == 256, "DuckIceRequest.cache_max_bytes offset changed");
static_assert(offsetof(DuckIceRequest, max_in_flight_requests) == 264, "DuckIceRequest.max_in_flight_requests offset changed");
static_assert(offsetof(DuckIceRequest, request_timeout_sec) == 272, "DuckIceRequest.request_timeout_sec offset changed");
static_assert(offsetof(DuckIceRequest, request_max_retries) == 280, "DuckIceRequest.request_max_retries offset changed");
static_assert(sizeof(DuckIceRuntimeStats) == 48, "DuckIceRuntimeStats layout changed");
static_assert(alignof(DuckIceRuntimeStats) == 8, "DuckIceRuntimeStats alignment changed");
static_assert(sizeof(DuckIceColumn) == 56, "DuckIceColumn layout changed");
static_assert(alignof(DuckIceColumn) == 8, "DuckIceColumn alignment changed");
static_assert(sizeof(DuckIceBatch) == 24, "DuckIceBatch layout changed");
static_assert(alignof(DuckIceBatch) == 8, "DuckIceBatch alignment changed");
static_assert(sizeof(DuckIceError) == 24, "DuckIceError layout changed");
static_assert(alignof(DuckIceError) == 8, "DuckIceError alignment changed");
#endif

#endif /* DUCKICE_FFI_H */
