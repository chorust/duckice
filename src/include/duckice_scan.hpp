// DuckIce host layer: shared declarations for the C++ side of the internal C ABI.
//
// Everything here lives inside the loadable extension. Nothing is exported
// except the DuckDB extension entry point that registers the table functions.

#ifndef DUCKICE_SCAN_HPP
#define DUCKICE_SCAN_HPP

#include "duckice_ffi.h"

#include "duckdb/function/function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

#include <memory>
#include <vector>

namespace duckice {

#ifdef DUCKICE_DUCKDB_V2
using ColumnNames = duckdb::vector<duckdb::Identifier>;
#else
using ColumnNames = duckdb::vector<std::string>;
#endif

inline void SetOutputCardinality(duckdb::DataChunk &output, duckdb::idx_t count) {
#ifdef DUCKICE_DUCKDB_V2
	output.SetChildCardinality(count);
#else
	output.SetCardinality(count);
#endif
}

//===----------------------------------------------------------------------===//
// Rust ABI wrappers
//===----------------------------------------------------------------------===//

// Map an ABI error code onto the DuckDB exception the SQL contract specifies.
duckdb::ExceptionType ErrorToExceptionType(uint32_t code);
duckdb::Exception ErrorToException(uint32_t code, const std::string &message);

// Copy the redacted message out of an Error record; Rust keeps ownership.
std::string ErrorText(DuckIceError *error);

inline uint32_t AbiNext(DuckIceScan *scan, uint32_t wait_ms, const DuckIceBatch **out, DuckIceError **err) {
	return duckice_next(scan, wait_ms, out, err);
}
inline void AbiReleaseBatch(DuckIceScan *scan, const DuckIceBatch *batch) {
	duckice_release_batch(scan, batch);
}
inline void AbiCancel(DuckIceScan *scan) {
	duckice_cancel(scan);
}
inline void AbiClose(DuckIceScan *scan) {
	duckice_close(scan);
}
inline void AbiFreeError(DuckIceError *error) {
	duckice_free_error(error);
}

struct CacheStatsPair {
	DuckIceCacheStats meta{};
	DuckIceCacheStats tiles{};
};

struct RuntimeStatsPair {
	DuckIceRuntimeStats runtime{};
	DuckIceRuntimeStats last_query{};
};

struct LiveTransportOptions {
	uint64_t max_in_flight_requests = 8ULL;
	uint64_t request_timeout_sec = 120ULL;
	uint64_t request_max_retries = 2ULL;
};

// Populate live cache/transport settings from DuckDB options onto `req`.
// `cache_dir_storage` must outlive `runtime.Start(req)`.
void ApplyLiveCacheOptions(duckdb::ClientContext &context, DuckIceRequest &req, std::string &cache_dir_storage);
void ApplyLiveTransportOptions(duckdb::ClientContext &context, DuckIceRequest &req);
void ReadLiveCacheOptions(duckdb::ClientContext &context, uint64_t &meta_cache_bytes, std::string &cache_dir,
                          uint64_t &cache_max_bytes);
LiveTransportOptions ReadLiveTransportOptions(duckdb::ClientContext &context);

// One Rust runtime per DuckDB DatabaseInstance. The handle is attached to the
// database so every connection in the instance shares the bounded runtime.
class RuntimeHandle {
public:
	static RuntimeHandle &Get(duckdb::ClientContext &context);
	DuckIceRuntime *Abi() const;
	// Copies `request` and starts a scan; throws the mapped exception on a
	// synchronous failure.
	DuckIceScan *Start(const DuckIceRequest &request);
	CacheStatsPair GetCacheStats(const std::string &cache_dir, uint64_t cache_max_bytes, uint64_t meta_cache_bytes);
	RuntimeStatsPair GetRuntimeStats();
	void ClearCache(const std::string &cache_dir);
	void Shutdown();

private:
	RuntimeHandle();
	~RuntimeHandle();
	DuckIceRuntime *runtime = nullptr;
};

// Owned copy of an ABI request. Bind data holds this; nothing points into
// DuckDB Value memory once bind returns.
class BoundRequest {
public:
	BoundRequest();
	explicit BoundRequest(const DuckIceRequest &request);
	BoundRequest(const BoundRequest &) = delete;
	BoundRequest &operator=(const BoundRequest &) = delete;
	BoundRequest(BoundRequest &&other) noexcept;
	BoundRequest &operator=(BoundRequest &&other) noexcept;
	~BoundRequest();

	std::unique_ptr<BoundRequest> Copy() const;
	bool Equals(const BoundRequest &other) const;
	const DuckIceRequest &Abi() const { return request; }
	void RebindPointers();

	struct PointEntry {
		std::string id;
		double latitude = 0.0;
		double longitude = 0.0;
		bool operator==(const PointEntry &rhs) const {
			return id == rhs.id && latitude == rhs.latitude && longitude == rhs.longitude;
		}
	};

	// Owned byte storage for every variable-length field, in ABI field order.
	std::string source;
	std::string catalog_url;
	std::string snapshot_id;
	std::string variable;
	std::vector<std::string> variables;
	std::vector<std::pair<std::string, std::string>> regions; // id, wkb
	std::vector<PointEntry> points;
	std::string statistic;
	std::vector<std::string> statistics;

private:
	DuckIceRequest request;
	std::vector<DuckIceBytes> variable_records;
	std::vector<DuckIceRegion> region_records;
	std::vector<DuckIcePoint> point_records;
	std::vector<DuckIceBytes> statistic_records;
};

struct ScanBindData : public duckdb::TableFunctionData {
	std::unique_ptr<BoundRequest> request;
	std::string description;
	bool projection_pushdown = false;
	uint64_t var_col_start = 0;
	uint64_t var_col_count = 0;

	ScanBindData(std::unique_ptr<BoundRequest> request_p, const std::string &description_p,
	             bool projection_pushdown_p = false, uint64_t var_col_start_p = 0, uint64_t var_col_count_p = 0);
	duckdb::unique_ptr<duckdb::FunctionData> Copy() const override;
	bool Equals(const duckdb::FunctionData &other) const override;
	bool SupportStatementCache() const override;
};

struct ScanGlobalState : public duckdb::GlobalTableFunctionState {
	DuckIceScan *scan = nullptr;
	const DuckIceBatch *batch = nullptr;
	idx_t cursor = 0;
	bool finished = false;
	duckdb::vector<duckdb::column_t> projected_column_ids;

	ScanGlobalState(duckdb::ClientContext &context, const ScanBindData &bind,
	                const duckdb::vector<duckdb::column_t> &column_ids);
	~ScanGlobalState() override;
	void ReleaseBatch();
	void Fail(uint32_t status, DuckIceError *error);
	duckdb::idx_t MaxThreads() const override {
		return 1;
	}
};

struct ScanLocalState : public duckdb::LocalTableFunctionState {
};

void RequireExternalAccess(duckdb::ClientContext &context);
bool IsInterrupted(duckdb::ClientContext &context);

// Copies rows [start, start + count) of `batch` into `output` (DuckDB-owned
// memory). When `column_ids` is non-null and non-empty, projects those column
// indices into `output` (skipping virtual columns such as COLUMN_IDENTIFIER_EMPTY).
// Throws InternalException on malformed batch structures.
void CopyBatchSegment(const DuckIceBatch &batch, duckdb::DataChunk &output, duckdb::idx_t start,
                      duckdb::idx_t count, const std::string &statistic,
                      const duckdb::vector<duckdb::column_t> *column_ids = nullptr);

// `bind` fills return_types/names and returns a ScanBindData. The shared shell
// supplies init_global/init_local/scan and the per-execution permission check.
duckdb::TableFunction MakeScanFunction(const char *name, const duckdb::vector<duckdb::LogicalType> &arguments,
                                       duckdb::table_function_bind_t bind, bool projection_pushdown = false);

} // namespace duckice

#endif // DUCKICE_SCAN_HPP
