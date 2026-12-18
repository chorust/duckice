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

typedef struct DuckIceRequest {
    uint32_t abi;
    uint32_t size;
    uint32_t op;
    uint32_t flags;
    DuckIceBytes source;
    DuckIceBytes catalog_url;
    DuckIceBytes snapshot_id;
    DuckIceBytes variable;
    int64_t init_us;
    int64_t min_sec;
    int64_t max_sec;
    double xy[4];
    const DuckIceRegion *regions;
    uint64_t region_count;
} DuckIceRequest;

typedef struct DuckIceColumn {
    uint32_t kind;
    uint32_t reserved;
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

enum DuckIceAbiVersion {
    DUCKICE_ABI_VERSION = 1,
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
};

enum DuckIceOperation {
    DUCKICE_OP_CATALOG = 1,
    DUCKICE_OP_VARIABLES = 2,
    DUCKICE_OP_POINT = 3,
    DUCKICE_OP_BBOX = 4,
    DUCKICE_OP_REGIONS = 5,
#ifdef DUCKICE_TESTING
    DUCKICE_OP_TEST_HTTPS = 6,
    DUCKICE_OP_TEST_GEOS = 7,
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

#ifdef __cplusplus
} /* extern "C" */

static_assert(sizeof(DuckIceBytes) == 16, "DuckIceBytes layout changed");
static_assert(sizeof(DuckIceRegion) == 32, "DuckIceRegion layout changed");
static_assert(sizeof(DuckIceRequest) == 152, "DuckIceRequest layout changed");
static_assert(offsetof(DuckIceRequest, regions) == 136, "DuckIceRequest.regions offset changed");
static_assert(sizeof(DuckIceColumn) == 56, "DuckIceColumn layout changed");
static_assert(sizeof(DuckIceBatch) == 24, "DuckIceBatch layout changed");
static_assert(sizeof(DuckIceError) == 24, "DuckIceError layout changed");
#endif

#endif /* DUCKICE_FFI_H */
