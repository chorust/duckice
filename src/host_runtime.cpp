// DuckIce host layer: runtime handle, request ownership and error mapping for
// the C++ side of the internal C ABI.

#include "duckice_scan.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <algorithm>
#include <cstring>

namespace duckice {
using namespace duckdb;

//===----------------------------------------------------------------------===//
// Errors
//===----------------------------------------------------------------------===//

static string SanitizeMessage(const char *text, uint64_t len) {
	// Rust already redacts credentials and query strings and delivers UTF-8
	// bytes with an explicit byte length (not NUL-terminated). Bound the copy
	// by len and drop embedded NULs so DuckDB's error path stays well-formed.
	static constexpr size_t MAX_ERROR_BYTES = 4096;
	const size_t limit = static_cast<size_t>(std::min<uint64_t>(len, MAX_ERROR_BYTES));
	string result;
	result.reserve(limit);
	for (uint64_t i = 0; i < len && result.size() < MAX_ERROR_BYTES; ++i) {
		if (text[i] != '\0') {
			result.push_back(text[i]);
		}
	}
	return result;
}

std::string ErrorText(DuckIceError *error) {
	if (!error) {
		return "DuckIce: scan failed without an error record";
	}
	const char *text = reinterpret_cast<const char *>(error->message.ptr);
	if (!text || error->message.len == 0) {
		return "DuckIce: scan failed with an empty error message";
	}
	return SanitizeMessage(text, error->message.len);
}

ExceptionType ErrorToExceptionType(uint32_t code) {
	switch (code) {
	case DUCKICE_ERROR_SOURCE:
		return ExceptionType::INVALID_INPUT;
	case DUCKICE_ERROR_CATALOG:
		return ExceptionType::IO;
	case DUCKICE_ERROR_ACCESS:
		return ExceptionType::PERMISSION;
	case DUCKICE_ERROR_TRANSPORT:
		return ExceptionType::IO;
	case DUCKICE_ERROR_SNAPSHOT:
		return ExceptionType::INVALID_INPUT;
	case DUCKICE_ERROR_LAYOUT:
		return ExceptionType::INVALID_INPUT;
	case DUCKICE_ERROR_SELECTION:
		return ExceptionType::INVALID_INPUT;
	case DUCKICE_ERROR_REGION_INPUT:
		return ExceptionType::INVALID_INPUT;
	case DUCKICE_ERROR_RESOURCE:
		return ExceptionType::OUT_OF_RANGE;
	case DUCKICE_ERROR_CANCELLED:
		return ExceptionType::INTERRUPT;
	case DUCKICE_ERROR_INTERNAL:
	default:
		return ExceptionType::INTERNAL;
	}
}

Exception ErrorToException(uint32_t code, const std::string &message) {
	string text = "DuckIce: " + message;
	switch (ErrorToExceptionType(code)) {
	case ExceptionType::INVALID_INPUT:
		return InvalidInputException(text);
	case ExceptionType::IO:
		return IOException(text);
	case ExceptionType::PERMISSION:
		return PermissionException(text);
	case ExceptionType::OUT_OF_RANGE:
		return OutOfRangeException(text);
	case ExceptionType::INTERRUPT:
		return InterruptException();
	case ExceptionType::INTERNAL:
	default:
		return InternalException(text);
	}
}

//===----------------------------------------------------------------------===//
// BoundRequest
//===----------------------------------------------------------------------===//

static void AssignBytes(DuckIceBytes &field, const std::string &storage) {
	field.ptr = storage.empty() ? nullptr : reinterpret_cast<const uint8_t *>(storage.data());
	field.len = storage.size();
}

BoundRequest::BoundRequest() {
	memset(&request, 0, sizeof(request));
	request.abi = DUCKICE_ABI_VERSION;
	request.size = sizeof(DuckIceRequest);
}

BoundRequest::BoundRequest(const DuckIceRequest &request_p) : BoundRequest() {
	const uint8_t *p = request_p.source.ptr;
	if (request_p.source.len > 0 && p) {
		source.assign(reinterpret_cast<const char *>(p), request_p.source.len);
	}
	p = request_p.catalog_url.ptr;
	if (request_p.catalog_url.len > 0 && p) {
		catalog_url.assign(reinterpret_cast<const char *>(p), request_p.catalog_url.len);
	}
	p = request_p.snapshot_id.ptr;
	if (request_p.snapshot_id.len > 0 && p) {
		snapshot_id.assign(reinterpret_cast<const char *>(p), request_p.snapshot_id.len);
	}
	p = request_p.variable.ptr;
	if (request_p.variable.len > 0 && p) {
		variable.assign(reinterpret_cast<const char *>(p), request_p.variable.len);
	}
	variables.reserve(request_p.variable_count);
	for (uint64_t i = 0; i < request_p.variable_count; i++) {
		const DuckIceBytes &entry = request_p.variables[i];
		std::string name;
		if (entry.len > 0 && entry.ptr) {
			name.assign(reinterpret_cast<const char *>(entry.ptr), entry.len);
		}
		variables.push_back(std::move(name));
	}
	for (uint64_t i = 0; i < request_p.region_count; i++) {
		const DuckIceRegion &region = request_p.regions[i];
		std::string id;
		std::string wkb;
		if (region.id.len > 0 && region.id.ptr) {
			id.assign(reinterpret_cast<const char *>(region.id.ptr), region.id.len);
		}
		if (region.wkb.len > 0 && region.wkb.ptr) {
			wkb.assign(reinterpret_cast<const char *>(region.wkb.ptr), region.wkb.len);
		}
		regions.emplace_back(std::move(id), std::move(wkb));
	}
	points.reserve(request_p.point_count);
	for (uint64_t i = 0; i < request_p.point_count; i++) {
		const DuckIcePoint &pt = request_p.points[i];
		PointEntry entry;
		if (pt.id.len > 0 && pt.id.ptr) {
			entry.id.assign(reinterpret_cast<const char *>(pt.id.ptr), pt.id.len);
		}
		entry.latitude = pt.latitude;
		entry.longitude = pt.longitude;
		points.push_back(std::move(entry));
	}
	if (request_p.statistic.len > 0 && request_p.statistic.ptr) {
		statistic.assign(reinterpret_cast<const char *>(request_p.statistic.ptr), request_p.statistic.len);
	}
	statistics.reserve(request_p.statistic_count);
	for (uint64_t i = 0; i < request_p.statistic_count; i++) {
		const DuckIceBytes &entry = request_p.statistics[i];
		std::string label;
		if (entry.len > 0 && entry.ptr) {
			label.assign(reinterpret_cast<const char *>(entry.ptr), entry.len);
		}
		statistics.push_back(std::move(label));
	}
	request = request_p;
	RebindPointers();
}

BoundRequest::BoundRequest(BoundRequest &&other) noexcept : BoundRequest() {
	*this = std::move(other);
}

BoundRequest &BoundRequest::operator=(BoundRequest &&other) noexcept {
	source = std::move(other.source);
	catalog_url = std::move(other.catalog_url);
	snapshot_id = std::move(other.snapshot_id);
	variable = std::move(other.variable);
	variables = std::move(other.variables);
	regions = std::move(other.regions);
	points = std::move(other.points);
	statistic = std::move(other.statistic);
	statistics = std::move(other.statistics);
	request = other.request;
	RebindPointers();
	return *this;
}

BoundRequest::~BoundRequest() = default;

void BoundRequest::RebindPointers() {
	AssignBytes(request.source, source);
	AssignBytes(request.catalog_url, catalog_url);
	AssignBytes(request.snapshot_id, snapshot_id);
	AssignBytes(request.variable, variable);
	AssignBytes(request.statistic, statistic);
	variable_records.clear();
	variable_records.reserve(variables.size());
	for (auto &name : variables) {
		DuckIceBytes record;
		memset(&record, 0, sizeof(record));
		AssignBytes(record, name);
		variable_records.push_back(record);
	}
	request.variables = variable_records.empty() ? nullptr : variable_records.data();
	request.variable_count = variable_records.size();
	region_records.clear();
	region_records.reserve(regions.size());
	for (auto &region : regions) {
		DuckIceRegion record;
		memset(&record, 0, sizeof(record));
		AssignBytes(record.id, region.first);
		AssignBytes(record.wkb, region.second);
		region_records.push_back(record);
	}
	request.regions = region_records.empty() ? nullptr : region_records.data();
	request.region_count = region_records.size();
	point_records.clear();
	point_records.reserve(points.size());
	for (auto &pt : points) {
		DuckIcePoint record;
		memset(&record, 0, sizeof(record));
		AssignBytes(record.id, pt.id);
		record.latitude = pt.latitude;
		record.longitude = pt.longitude;
		point_records.push_back(record);
	}
	request.points = point_records.empty() ? nullptr : point_records.data();
	request.point_count = point_records.size();
	statistic_records.clear();
	statistic_records.reserve(statistics.size());
	for (auto &label : statistics) {
		DuckIceBytes record;
		memset(&record, 0, sizeof(record));
		AssignBytes(record, label);
		statistic_records.push_back(record);
	}
	request.statistics = statistic_records.empty() ? nullptr : statistic_records.data();
	request.statistic_count = statistic_records.size();
}

std::unique_ptr<BoundRequest> BoundRequest::Copy() const {
	return std::make_unique<BoundRequest>(Abi());
}

bool BoundRequest::Equals(const BoundRequest &other) const {
	if (request.op != other.request.op || request.flags != other.request.flags ||
	    request.init_us != other.request.init_us || request.min_sec != other.request.min_sec ||
	    request.max_sec != other.request.max_sec ||
	    request.execution_timeout_sec != other.request.execution_timeout_sec) {
		return false;
	}
	for (idx_t i = 0; i < 4; i++) {
		if (request.xy[i] != other.request.xy[i]) {
			return false;
		}
	}
	return source == other.source && catalog_url == other.catalog_url && snapshot_id == other.snapshot_id &&
	       variable == other.variable && variables == other.variables && regions == other.regions &&
	       points == other.points && statistic == other.statistic && statistics == other.statistics;
}

//===----------------------------------------------------------------------===//
// RuntimeHandle: one Rust runtime per DatabaseInstance
//===----------------------------------------------------------------------===//

class RuntimeState final : public ObjectCacheEntry {
public:
	static string ObjectType() {
		return "duckice_runtime";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// Non-evictable: lives for the exact lifetime of the owning DatabaseInstance.
		return optional_idx();
	}
	RuntimeState() {
		DuckIceError *error = nullptr;
		uint32_t status = duckice_runtime_create(&runtime, &error);
		if (status != DUCKICE_STATUS_OK || !runtime) {
			string message = ErrorText(error);
			if (error) {
				AbiFreeError(error);
			}
			throw ErrorToException(DUCKICE_ERROR_INTERNAL, message);
		}
	}
	~RuntimeState() override {
		if (runtime) {
			duckice_runtime_destroy(runtime);
			runtime = nullptr;
		}
	}
	DuckIceRuntime *runtime = nullptr;
};

RuntimeHandle::RuntimeHandle() = default;
RuntimeHandle::~RuntimeHandle() = default;

RuntimeHandle &RuntimeHandle::Get(ClientContext &context) {
	// Store one non-evictable RuntimeState in the DatabaseInstance's ObjectCache
	// so every connection in the instance shares the bounded runtime and
	// duckice_runtime_destroy runs automatically when the database closes.
	auto &cache = ObjectCache::GetObjectCache(context);
	auto slot = cache.GetOrCreate<RuntimeState>(RuntimeState::ObjectType());
	thread_local RuntimeHandle handle;
	handle.runtime = slot->runtime;
	return handle;
}

DuckIceRuntime *RuntimeHandle::Abi() const {
	return runtime;
}

DuckIceScan *RuntimeHandle::Start(const DuckIceRequest &request) {
	DuckIceScan *scan = nullptr;
	DuckIceError *error = nullptr;
	uint32_t status = duckice_start(runtime, &request, &scan, &error);
	if (status != DUCKICE_STATUS_OK || !scan) {
		string message = ErrorText(error);
		uint32_t code = error ? error->code : DUCKICE_ERROR_INTERNAL;
		if (error) {
			AbiFreeError(error);
		}
		throw ErrorToException(code, message);
	}
	return scan;
}

void ReadLiveCacheOptions(ClientContext &context, uint64_t &meta_cache_bytes, std::string &cache_dir,
                          uint64_t &cache_max_bytes) {
	meta_cache_bytes = 33554432ULL;
	cache_dir.clear();
	cache_max_bytes = 2147483648ULL;
	Value v;
	if (context.TryGetCurrentSetting("duckice_meta_cache_bytes", v) && !v.IsNull()) {
		meta_cache_bytes = UBigIntValue::Get(v.DefaultCastAs(LogicalType::UBIGINT));
		if (meta_cache_bytes > 268435456ULL) {
			throw OutOfRangeException("DuckIce: duckice_meta_cache_bytes exceeds the maximum of 268435456 (256 MiB)");
		}
	}
	if (context.TryGetCurrentSetting("duckice_cache_dir", v) && !v.IsNull()) {
		cache_dir = StringValue::Get(v.DefaultCastAs(LogicalType::VARCHAR));
	}
	if (context.TryGetCurrentSetting("duckice_cache_max_bytes", v) && !v.IsNull()) {
		cache_max_bytes = UBigIntValue::Get(v.DefaultCastAs(LogicalType::UBIGINT));
	}
}

void ApplyLiveCacheOptions(ClientContext &context, DuckIceRequest &req, std::string &cache_dir_storage) {
	uint64_t meta_bytes = 0;
	uint64_t max_bytes = 0;
	ReadLiveCacheOptions(context, meta_bytes, cache_dir_storage, max_bytes);
	req.meta_cache_bytes = meta_bytes;
	req.cache_dir.ptr =
	    cache_dir_storage.empty() ? nullptr : reinterpret_cast<const uint8_t *>(cache_dir_storage.data());
	req.cache_dir.len = cache_dir_storage.size();
	req.cache_max_bytes = max_bytes;
}

LiveTransportOptions ReadLiveTransportOptions(ClientContext &context) {
	LiveTransportOptions opts;
	Value v;
	if (context.TryGetCurrentSetting("duckice_max_in_flight_requests", v) && !v.IsNull()) {
		opts.max_in_flight_requests = UBigIntValue::Get(v.DefaultCastAs(LogicalType::UBIGINT));
		if (opts.max_in_flight_requests < 1ULL || opts.max_in_flight_requests > 64ULL) {
			throw OutOfRangeException("DuckIce: duckice_max_in_flight_requests must be between 1 and 64");
		}
	}
	if (context.TryGetCurrentSetting("duckice_request_timeout_sec", v) && !v.IsNull()) {
		opts.request_timeout_sec = UBigIntValue::Get(v.DefaultCastAs(LogicalType::UBIGINT));
		if (opts.request_timeout_sec < 1ULL || opts.request_timeout_sec > 86400ULL) {
			throw OutOfRangeException("DuckIce: duckice_request_timeout_sec must be between 1 and 86400");
		}
	}
	if (context.TryGetCurrentSetting("duckice_request_max_retries", v) && !v.IsNull()) {
		opts.request_max_retries = UBigIntValue::Get(v.DefaultCastAs(LogicalType::UBIGINT));
		if (opts.request_max_retries > 10ULL) {
			throw OutOfRangeException("DuckIce: duckice_request_max_retries must be between 0 and 10");
		}
	}
	return opts;
}

void ApplyLiveTransportOptions(ClientContext &context, DuckIceRequest &req) {
	const auto opts = ReadLiveTransportOptions(context);
	req.flags |= DUCKICE_FLAG_REQUEST_OPTIONS;
	req.max_in_flight_requests = opts.max_in_flight_requests;
	req.request_timeout_sec = opts.request_timeout_sec;
	req.request_max_retries = opts.request_max_retries;
}

RuntimeStatsPair RuntimeHandle::GetRuntimeStats() {
	RuntimeStatsPair out;
	DuckIceError *error = nullptr;
	uint32_t status = duckice_runtime_stats(runtime, &out.runtime, &out.last_query, &error);
	if (status != DUCKICE_STATUS_OK) {
		string message = ErrorText(error);
		uint32_t code = error ? error->code : DUCKICE_ERROR_INTERNAL;
		if (error) {
			AbiFreeError(error);
		}
		throw ErrorToException(code, message);
	}
	return out;
}

CacheStatsPair RuntimeHandle::GetCacheStats(const std::string &cache_dir, uint64_t cache_max_bytes,
                                            uint64_t meta_cache_bytes) {
	CacheStatsPair out;
	DuckIceBytes dir_bytes{cache_dir.empty() ? nullptr : reinterpret_cast<const uint8_t *>(cache_dir.data()),
	                       cache_dir.size()};
	DuckIceError *error = nullptr;
	uint32_t status = duckice_cache_stats(runtime, dir_bytes, cache_max_bytes, meta_cache_bytes, &out.meta,
	                                      &out.tiles, &error);
	if (status != DUCKICE_STATUS_OK) {
		string message = ErrorText(error);
		uint32_t code = error ? error->code : DUCKICE_ERROR_INTERNAL;
		if (error) {
			AbiFreeError(error);
		}
		throw ErrorToException(code, message);
	}
	return out;
}

void RuntimeHandle::ClearCache(const std::string &cache_dir) {
	DuckIceBytes dir_bytes{cache_dir.empty() ? nullptr : reinterpret_cast<const uint8_t *>(cache_dir.data()),
	                       cache_dir.size()};
	DuckIceError *error = nullptr;
	uint32_t status = duckice_cache_clear(runtime, dir_bytes, &error);
	if (status != DUCKICE_STATUS_OK) {
		string message = ErrorText(error);
		uint32_t code = error ? error->code : DUCKICE_ERROR_INTERNAL;
		if (error) {
			AbiFreeError(error);
		}
		throw ErrorToException(code, message);
	}
}

void RuntimeHandle::Shutdown() {
	if (runtime) {
		duckice_runtime_destroy(runtime);
		runtime = nullptr;
	}
}

} // namespace duckice
