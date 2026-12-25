// DuckIce table functions.
//
// Release builds register nothing yet (the user-facing read functions land in
// T025/T035/T042); test builds additionally register the two probes required by
// the M0 acceptance (T007/T012):
//   duckice_test_https(url VARCHAR) -> TABLE(marker VARCHAR)
//   duckice_test_geos(wkb BLOB)     -> TABLE(result VARCHAR)
// Both are compiled only when DUCKICE_TESTING is defined, and the Rust side
// rejects their op codes when built without the `test-probes` feature.

#include "duckice_extension.hpp"
#include "duckice_scan.hpp"

#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/function/pragma_function.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/value.hpp"

#include <cmath>
#include <cstring>
#include <limits>
#include <string_view>
#include <unordered_set>

namespace duckice {

namespace {

constexpr uint64_t MIB = 1024ULL * 1024ULL;
constexpr uint64_t PER_REGION_MAX_WKB_BYTES = 1ULL * MIB;
constexpr uint64_t PER_SCAN_MAX_WKB_BYTES = 16ULL * MIB;
constexpr uint64_t PER_REGION_MAX_PAIRS = 65536ULL;
constexpr uint64_t PER_SCAN_MAX_PAIRS = 1048576ULL;
constexpr uint64_t PER_REGION_MAX_G_BYTES = 2ULL * MIB;
constexpr uint64_t PER_SCAN_MAX_BUDGET_B = 64ULL * MIB;
constexpr uint64_t MAX_VARIABLES = 64ULL;
constexpr uint64_t MAX_POINTS = 4096ULL;
constexpr uint64_t PER_POINT_MAX_ID_BYTES = 1024ULL;
constexpr uint64_t PER_SCAN_MAX_POINT_ID_BYTES = 4ULL * MIB;

inline bool CheckedAddU64(uint64_t a, uint64_t b, uint64_t &out) {
	return !__builtin_add_overflow(a, b, &out);
}

inline bool CheckedMulU64(uint64_t a, uint64_t b, uint64_t &out) {
	return !__builtin_mul_overflow(a, b, &out);
}

struct WkbCounts {
	uint64_t pairs = 0;
	uint64_t rings = 0;
	uint64_t polygons = 0;
};

class ReadOnlyWkbCursor {
public:
	ReadOnlyWkbCursor(const uint8_t *data_p, size_t len_p) : data(data_p), len(len_p), offset(0) {
	}

	size_t Remaining() const {
		return len - offset;
	}

	uint8_t ReadU8() {
		if (offset >= len) {
			throw duckdb::InvalidInputException("read_icechunk_regions: WKB is truncated");
		}
		return data[offset++];
	}

	bool ReadLittleEndian() {
		uint8_t order = ReadU8();
		if (order == 0) {
			return false;
		}
		if (order == 1) {
			return true;
		}
		throw duckdb::InvalidInputException("read_icechunk_regions: invalid WKB byte order flag");
	}

	uint32_t ReadU32(bool little_endian) {
		if (Remaining() < 4) {
			throw duckdb::InvalidInputException("read_icechunk_regions: WKB is truncated");
		}
		const uint8_t *p = data + offset;
		offset += 4;
		if (little_endian) {
			return uint32_t(p[0]) | (uint32_t(p[1]) << 8) | (uint32_t(p[2]) << 16) | (uint32_t(p[3]) << 24);
		}
		return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | uint32_t(p[3]);
	}

	void SkipBytes(uint64_t count) {
		if (count > static_cast<uint64_t>(Remaining())) {
			throw duckdb::InvalidInputException("read_icechunk_regions: WKB count exceeds remaining bytes");
		}
		offset += static_cast<size_t>(count);
	}

	WkbCounts ReadPolygonBody(bool little_endian) {
		uint32_t num_rings = ReadU32(little_endian);
		if (num_rings == 0) {
			throw duckdb::InvalidInputException("read_icechunk_regions: empty Polygon WKB is rejected");
		}
		uint64_t min_ring_bytes = 0;
		if (!CheckedMulU64(num_rings, 4ULL, min_ring_bytes) || min_ring_bytes > static_cast<uint64_t>(Remaining())) {
			throw duckdb::InvalidInputException("read_icechunk_regions: WKB polygon ring count exceeds remaining bytes");
		}
		WkbCounts counts;
		counts.rings = num_rings;
		counts.polygons = 1;
		for (uint32_t r = 0; r < num_rings; ++r) {
			uint32_t num_points = ReadU32(little_endian);
			if (num_points == 0) {
				throw duckdb::InvalidInputException("read_icechunk_regions: empty ring in Polygon WKB is rejected");
			}
			uint64_t coord_bytes = 0;
			if (!CheckedMulU64(num_points, 16ULL, coord_bytes)) {
				throw duckdb::InvalidInputException("read_icechunk_regions: WKB point byte count overflow");
			}
			SkipBytes(coord_bytes);
			if (!CheckedAddU64(counts.pairs, num_points, counts.pairs)) {
				throw duckdb::OutOfRangeException("read_icechunk_regions: WKB coordinate pair count overflow");
			}
		}
		return counts;
	}

	WkbCounts ReadGeometry() {
		bool little_endian = ReadLittleEndian();
		uint32_t geom_type = ReadU32(little_endian);
		if (geom_type == 3) {
			return ReadPolygonBody(little_endian);
		}
		if (geom_type == 6) {
			uint32_t num_polygons = ReadU32(little_endian);
			if (num_polygons == 0) {
				throw duckdb::InvalidInputException("read_icechunk_regions: empty MultiPolygon WKB is rejected");
			}
			uint64_t min_poly_bytes = 0;
			if (!CheckedMulU64(num_polygons, 9ULL, min_poly_bytes) ||
			    min_poly_bytes > static_cast<uint64_t>(Remaining())) {
				throw duckdb::InvalidInputException("read_icechunk_regions: WKB multipolygon count exceeds remaining bytes");
			}
			WkbCounts total;
			total.polygons = num_polygons;
			for (uint32_t p = 0; p < num_polygons; ++p) {
				bool child_le = ReadLittleEndian();
				if (ReadU32(child_le) != 3) {
					throw duckdb::InvalidInputException(
					    "read_icechunk_regions: MultiPolygon member must be standard 2D Polygon (3)");
				}
				WkbCounts child = ReadPolygonBody(child_le);
				if (!CheckedAddU64(total.pairs, child.pairs, total.pairs) ||
				    !CheckedAddU64(total.rings, child.rings, total.rings)) {
					throw duckdb::OutOfRangeException("read_icechunk_regions: WKB count overflow");
				}
			}
			return total;
		}
		throw duckdb::InvalidInputException(
		    "read_icechunk_regions: WKB must be standard 2D Polygon (3) or MultiPolygon (6)");
	}

private:
	const uint8_t *data;
	size_t len;
	size_t offset;
};

WkbCounts CountWkbReadOnly(const uint8_t *data, size_t len) {
	ReadOnlyWkbCursor cursor(data, len);
	WkbCounts counts = cursor.ReadGeometry();
	if (cursor.Remaining() != 0) {
		throw duckdb::InvalidInputException("read_icechunk_regions: WKB contains trailing bytes");
	}
	return counts;
}

const duckdb::Value *GetNamedParam(const duckdb::TableFunctionBindInput &input, const char *name) {
	auto it = input.named_parameters.find(name);
	return it == input.named_parameters.end() ? nullptr : &it->second;
}

int64_t HoursToSeconds(const duckdb::Value &v, const char *fn_name, const char *param_name) {
	if (!v.type().IsIntegral()) {
		throw duckdb::BinderException(std::string(fn_name) + " " + param_name +
		                              " must be an integer number of hours");
	}
	duckdb::Value big = v.DefaultCastAs(duckdb::LogicalType::BIGINT);
	int64_t hours = duckdb::BigIntValue::Get(big);
	if (hours < 0) {
		throw duckdb::InvalidInputException(std::string(fn_name) + " " + param_name +
		                                    " must be a non-negative integer");
	}
	int64_t seconds = 0;
	if (__builtin_mul_overflow(hours, int64_t(3600), &seconds)) {
		throw duckdb::InvalidInputException(std::string(fn_name) + " " + param_name +
		                                    " overflows when converted to seconds");
	}
	return seconds;
}

DuckIceBytes BorrowBytes(std::string_view value) {
	return DuckIceBytes{reinterpret_cast<const uint8_t *>(value.data()), value.size()};
}

void ValidateSource(const char *fn_name, const std::string &source, const std::string *catalog = nullptr) {
	if (duckice_validate_source(BorrowBytes(source), catalog ? BorrowBytes(*catalog) : DuckIceBytes{}) != 0) {
		throw duckdb::BinderException(std::string(fn_name) +
		    ": invalid source or catalog_url. Use an anonymous HTTPS URL and specify catalog_url only for a collection ID");
	}
}

std::string AsciiLower(std::string_view input) {
	std::string out;
	out.reserve(input.size());
	for (unsigned char c : input) {
		out.push_back((c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : static_cast<char>(c));
	}
	return out;
}

void ValidateWideVariableName(const char *fn_name, std::string_view name) {
	if (duckice_validate_wide_variable_name(BorrowBytes(name)) != 0) {
		throw duckdb::BinderException(std::string(fn_name) +
		                              " variable must be a non-blank root-group name without path traversal or control characters");
	}
}

enum class ReadSchema { PointOrBbox, Points, Regions };

bool IsReservedWideColumn(std::string_view lower_name, ReadSchema schema, bool has_statistic) {
	static const std::unordered_set<std::string_view> base = {
	    "repo_uri", "snapshot_id", "init_time", "lead_time_sec", "valid_time", "latitude", "longitude"};
	if (base.count(lower_name) > 0 || (has_statistic && lower_name == "statistic")) {
		return true;
	}
	if (schema == ReadSchema::Points &&
	    (lower_name == "point_id" || lower_name == "requested_latitude" || lower_name == "requested_longitude")) {
		return true;
	}
	if (schema == ReadSchema::Regions && lower_name == "region_id") {
		return true;
	}
	return false;
}

struct SharedReadParams {
	std::string source;
	std::string catalog_url;
	std::string snapshot_id;
	std::string statistic;
	std::vector<std::string> statistics;
	std::string variable;
	std::vector<std::string> variables;
	bool wide = false;
};

SharedReadParams ParseSharedReadParams(const char *fn_name, const duckdb::TableFunctionBindInput &input,
                                       DuckIceRequest &request, ReadSchema schema) {
	if (input.inputs.empty() || input.inputs[0].type() != duckdb::LogicalType::VARCHAR ||
	    input.inputs[0].IsNull()) {
		throw duckdb::BinderException(std::string(fn_name) + " requires a non-NULL VARCHAR source argument");
	}
	SharedReadParams out;
	out.source = duckdb::StringValue::Get(input.inputs[0]);

	const auto *statistic = GetNamedParam(input, "statistic");
	const auto *statistics = GetNamedParam(input, "statistics");
	if (statistic && statistics) {
		throw duckdb::BinderException(std::string(fn_name) + " accepts either statistic or statistics, not both");
	}
	const bool has_stat_col = (statistic != nullptr) || (statistics != nullptr);
	const duckdb::Value *var = GetNamedParam(input, "variable");
	const duckdb::Value *vars = GetNamedParam(input, "variables");
	if (var && vars) {
		throw duckdb::BinderException(std::string(fn_name) + " accepts either variable or variables, not both");
	}
	if (!var && !vars) {
		throw duckdb::BinderException(std::string(fn_name) + " requires either variable or variables");
	}
	if (var) {
		if (var->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) + ": explicit NULL is not allowed for variable");
		}
		out.variable = duckdb::StringValue::Get(var->DefaultCastAs(duckdb::LogicalType::VARCHAR));
	} else {
		if (vars->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) + ": explicit NULL is not allowed for variables");
		}
		const auto &list_type = vars->type();
		if (list_type.id() != duckdb::LogicalTypeId::LIST ||
		    duckdb::ListType::GetChildType(list_type) != duckdb::LogicalType::VARCHAR) {
			throw duckdb::BinderException(std::string(fn_name) + " variables must be a VARCHAR[] list");
		}
		const auto &children = duckdb::ListValue::GetChildren(*vars);
		if (children.empty()) {
			throw duckdb::BinderException(std::string(fn_name) + " variables must contain at least one variable");
		}
		if (children.size() > MAX_VARIABLES) {
			throw duckdb::OutOfRangeException(std::string(fn_name) + " variables exceeds the maximum of 64");
		}
		std::unordered_set<std::string> seen;
		seen.reserve(children.size());
		out.variables.reserve(children.size());
		for (const auto &item : children) {
			if (item.IsNull()) {
				throw duckdb::BinderException(std::string(fn_name) + " variables must not contain NULL");
			}
			std::string name = duckdb::StringValue::Get(item);
			ValidateWideVariableName(fn_name, name);
			std::string lower = AsciiLower(name);
			if (IsReservedWideColumn(lower, schema, has_stat_col)) {
				throw duckdb::BinderException(std::string(fn_name) + " variable '" + name +
				                              "' collides with a wide-table metadata column");
			}
			if (!seen.insert(std::move(lower)).second) {
				throw duckdb::BinderException(std::string(fn_name) +
				                              " variables must be unique (case-insensitive)");
			}
			out.variables.push_back(std::move(name));
		}
		out.wide = true;
		request.flags |= DUCKICE_FLAG_WIDE_VARIABLES;
	}

	if (statistic) {
		if (statistic->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) + ": explicit NULL is not allowed for statistic");
		}
		const auto &name = duckdb::StringValue::Get(*statistic);
		if (duckice_validate_statistic(BorrowBytes(name)) != 0) {
			throw duckdb::BinderException(std::string(fn_name) + " statistic must be non-blank");
		}
		out.statistic = name;
	} else if (statistics) {
		if (statistics->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) + ": explicit NULL is not allowed for statistics");
		}
		const auto &list_type = statistics->type();
		if (list_type.id() != duckdb::LogicalTypeId::LIST ||
		    duckdb::ListType::GetChildType(list_type) != duckdb::LogicalType::VARCHAR) {
			throw duckdb::BinderException(std::string(fn_name) + " statistics must be a VARCHAR[] list");
		}
		const auto &children = duckdb::ListValue::GetChildren(*statistics);
		if (children.empty()) {
			throw duckdb::BinderException(std::string(fn_name) + " statistics must contain at least one label");
		}
		if (children.size() > MAX_VARIABLES) {
			throw duckdb::OutOfRangeException(std::string(fn_name) + " statistics exceeds the maximum of 64");
		}
		std::unordered_set<std::string> seen;
		seen.reserve(children.size());
		out.statistics.reserve(children.size());
		for (const auto &item : children) {
			if (item.IsNull()) {
				throw duckdb::BinderException(std::string(fn_name) + " statistics must not contain NULL");
			}
			std::string name = duckdb::StringValue::Get(item);
			if (duckice_validate_statistic(BorrowBytes(name)) != 0) {
				throw duckdb::BinderException(std::string(fn_name) + " statistics labels must be non-blank");
			}
			if (!seen.insert(name).second) {
				throw duckdb::BinderException(std::string(fn_name) + " statistics labels must be unique");
			}
			out.statistics.push_back(std::move(name));
		}
	}

	if (const duckdb::Value *snap = GetNamedParam(input, "snapshot_id")) {
		if (snap->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) + ": explicit NULL is not allowed for snapshot_id");
		}
		out.snapshot_id = duckdb::StringValue::Get(snap->DefaultCastAs(duckdb::LogicalType::VARCHAR));
		if (out.snapshot_id.empty()) {
			throw duckdb::BinderException(std::string(fn_name) + " snapshot_id must not be empty");
		}
		request.flags |= DUCKICE_FLAG_EXPLICIT_SNAPSHOT;
	}

	if (const duckdb::Value *cat = GetNamedParam(input, "catalog_url")) {
		if (cat->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) + ": explicit NULL is not allowed for catalog_url");
		}
		out.catalog_url = duckdb::StringValue::Get(cat->DefaultCastAs(duckdb::LogicalType::VARCHAR));
		ValidateSource(fn_name, out.source, &out.catalog_url);
		request.flags |= DUCKICE_FLAG_COLLECTION_ID;
	} else {
		ValidateSource(fn_name, out.source);
	}

	const duckdb::Value *init = GetNamedParam(input, "init_time");
	if (!init || init->IsNull()) {
		throw duckdb::BinderException(std::string(fn_name) + " requires init_time");
	}
	duckdb::Value init_ts = init->DefaultCastAs(duckdb::LogicalType::TIMESTAMP_TZ);
	if (!init_ts.DefaultTryCastAs(duckdb::LogicalType::TIMESTAMP_TZ)) {
		throw duckdb::BinderException(std::string(fn_name) + " init_time must be a TIMESTAMP WITH TIME ZONE");
	}
	request.init_us = duckdb::TimestampValue::Get(init_ts).value;

	const duckdb::Value *lead = GetNamedParam(input, "lead_hours");
	if (!lead || lead->IsNull()) {
		throw duckdb::BinderException(std::string(fn_name) + " requires lead_hours");
	}
	int64_t min_sec = 0;
	if (const duckdb::Value *min_lead = GetNamedParam(input, "min_lead_hours")) {
		if (min_lead->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) + ": explicit NULL is not allowed for min_lead_hours");
		}
		min_sec = HoursToSeconds(*min_lead, fn_name, "min_lead_hours");
	}
	request.min_sec = min_sec;
	request.max_sec = HoursToSeconds(*lead, fn_name, "lead_hours");
	if (request.max_sec < request.min_sec) {
		throw duckdb::InvalidInputException(std::string(fn_name) +
		                                    " lead_hours must not be smaller than min_lead_hours");
	}
	if (const duckdb::Value *timeout = GetNamedParam(input, "execution_timeout_sec")) {
		if (timeout->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) +
			                              ": explicit NULL is not allowed for execution_timeout_sec");
		}
		int64_t seconds = duckdb::BigIntValue::Get(timeout->DefaultCastAs(duckdb::LogicalType::BIGINT));
		if (seconds <= 0 || seconds > 86400) {
			throw duckdb::OutOfRangeException(std::string(fn_name) +
			                                  " execution_timeout_sec must be between 1 and 86400");
		}
		request.execution_timeout_sec = static_cast<uint64_t>(seconds);
	}
	return out;
}

void AppendColumnName(ColumnNames &names, const std::string &name) {
#ifdef DUCKICE_DUCKDB_V2
	names.emplace_back(name);
#else
	names.push_back(name);
#endif
}

void AppendBaseReadSchema(duckdb::vector<duckdb::LogicalType> &return_types, ColumnNames &names) {
	return_types = {duckdb::LogicalType::VARCHAR,      duckdb::LogicalType::VARCHAR,
	                duckdb::LogicalType::VARCHAR,      duckdb::LogicalType::VARCHAR,
	                duckdb::LogicalType::TIMESTAMP_TZ, duckdb::LogicalType::BIGINT,
	                duckdb::LogicalType::TIMESTAMP_TZ, duckdb::LogicalType::DOUBLE,
	                duckdb::LogicalType::DOUBLE,       duckdb::LogicalType::FLOAT};
	names = {"repo_uri",  "snapshot_id",   "variable",   "units",    "init_time",
	         "lead_time_sec", "valid_time", "latitude", "longitude", "value"};
}

void AppendWideMetaSchema(duckdb::vector<duckdb::LogicalType> &return_types, ColumnNames &names) {
	return_types = {duckdb::LogicalType::VARCHAR,      duckdb::LogicalType::VARCHAR,
	                duckdb::LogicalType::TIMESTAMP_TZ, duckdb::LogicalType::BIGINT,
	                duckdb::LogicalType::TIMESTAMP_TZ, duckdb::LogicalType::DOUBLE,
	                duckdb::LogicalType::DOUBLE};
	names = {"repo_uri", "snapshot_id", "init_time", "lead_time_sec", "valid_time", "latitude", "longitude"};
}

void AppendPointMetaSchema(duckdb::vector<duckdb::LogicalType> &return_types, ColumnNames &names) {
	return_types.push_back(duckdb::LogicalType::VARCHAR);
	return_types.push_back(duckdb::LogicalType::DOUBLE);
	return_types.push_back(duckdb::LogicalType::DOUBLE);
	AppendColumnName(names, "point_id");
	AppendColumnName(names, "requested_latitude");
	AppendColumnName(names, "requested_longitude");
}

void AppendWideVarSchema(duckdb::vector<duckdb::LogicalType> &return_types, ColumnNames &names,
                         const std::vector<std::string> &variables) {
	for (const auto &var : variables) {
		return_types.push_back(duckdb::LogicalType::FLOAT);
		AppendColumnName(names, var);
	}
}

void FinishReadBind(BoundRequest &bound, SharedReadParams &&shared, ReadSchema schema,
                    duckdb::vector<duckdb::LogicalType> &return_types, ColumnNames &names) {
	bound.source = std::move(shared.source);
	bound.catalog_url = std::move(shared.catalog_url);
	bound.snapshot_id = std::move(shared.snapshot_id);
	bound.statistic = std::move(shared.statistic);
	bound.statistics = std::move(shared.statistics);
	bound.variable = std::move(shared.variable);
	bound.variables = std::move(shared.variables);
	bound.RebindPointers();

	if (shared.wide) {
		AppendWideMetaSchema(return_types, names);
	} else {
		AppendBaseReadSchema(return_types, names);
	}
	if (schema == ReadSchema::Points) {
		AppendPointMetaSchema(return_types, names);
	} else if (schema == ReadSchema::Regions) {
		return_types.push_back(duckdb::LogicalType::VARCHAR);
		AppendColumnName(names, "region_id");
	}
	if (shared.wide) {
		AppendWideVarSchema(return_types, names, bound.variables);
	}
	if (!bound.statistic.empty() || !bound.statistics.empty()) {
		return_types.push_back(duckdb::LogicalType::VARCHAR);
		AppendColumnName(names, "statistic");
	}
}

void ComputeVarColumnRange(const BoundRequest &bound, ReadSchema schema, uint64_t &var_start, uint64_t &var_count) {
	if (bound.variables.empty()) {
		var_start = 9;
		var_count = 1;
	} else {
		var_start = schema == ReadSchema::Points ? 10 : (schema == ReadSchema::Regions ? 8 : 7);
		var_count = static_cast<uint64_t>(bound.variables.size());
	}
}

void ParseMatchFlag(const char *fn_name, const duckdb::TableFunctionBindInput &input, DuckIceRequest &request,
                    bool default_nearest, bool allow_match) {
	const duckdb::Value *match = GetNamedParam(input, "match");
	if (match) {
		if (!allow_match) {
			throw duckdb::BinderException(std::string(fn_name) + " match is only supported with point or points");
		}
		if (match->IsNull()) {
			throw duckdb::BinderException(std::string(fn_name) + ": explicit NULL is not allowed for match");
		}
		const std::string mode = duckdb::StringValue::Get(match->DefaultCastAs(duckdb::LogicalType::VARCHAR));
		if (mode == "nearest") {
			request.flags |= DUCKICE_FLAG_MATCH_NEAREST;
		} else if (mode != "exact") {
			throw duckdb::BinderException(std::string(fn_name) + " match must be 'exact' or 'nearest'");
		}
	} else if (default_nearest) {
		request.flags |= DUCKICE_FLAG_MATCH_NEAREST;
	}
}

std::vector<BoundRequest::PointEntry> ParsePointsPreflight(const duckdb::Value &points_val) {
	if (points_val.IsNull()) {
		throw duckdb::BinderException("read_icechunk points must not be NULL");
	}
	const auto &list_type = points_val.type();
	if (list_type.id() != duckdb::LogicalTypeId::LIST ||
	    duckdb::ListType::GetChildType(list_type).id() != duckdb::LogicalTypeId::STRUCT) {
		throw duckdb::BinderException(
		    "read_icechunk points must be a list of STRUCT(id VARCHAR, latitude DOUBLE, longitude DOUBLE)");
	}
	const auto &children = duckdb::StructType::GetChildTypes(duckdb::ListType::GetChildType(list_type));
	if (children.size() != 3 || children[0].second != duckdb::LogicalType::VARCHAR ||
	    children[1].second != duckdb::LogicalType::DOUBLE || children[2].second != duckdb::LogicalType::DOUBLE) {
		throw duckdb::BinderException(
		    "read_icechunk points must be STRUCT(id VARCHAR, latitude DOUBLE, longitude DOUBLE)");
	}
	const auto &entries = duckdb::ListValue::GetChildren(points_val);
	if (entries.empty()) {
		throw duckdb::BinderException("read_icechunk requires between 1 and 4096 points");
	}
	if (entries.size() > MAX_POINTS) {
		throw duckdb::OutOfRangeException("read_icechunk points exceeds the maximum of 4096");
	}
	uint64_t total_id_bytes = 0;
	std::unordered_set<std::string_view> seen_ids;
	seen_ids.reserve(entries.size());
	for (const auto &entry : entries) {
		if (entry.IsNull()) {
			throw duckdb::BinderException("read_icechunk point elements must not be NULL");
		}
		const auto &fields = duckdb::StructValue::GetChildren(entry);
		if (fields[0].IsNull() || fields[1].IsNull() || fields[2].IsNull()) {
			throw duckdb::BinderException("read_icechunk point id, latitude, and longitude must not be NULL");
		}
		const auto &id_str = duckdb::StringValue::Get(fields[0]);
		if (duckice_validate_point_id(BorrowBytes(id_str)) != 0) {
			throw duckdb::BinderException("read_icechunk point ids must be non-blank");
		}
		const uint64_t id_len = static_cast<uint64_t>(id_str.size());
		if (id_len > PER_POINT_MAX_ID_BYTES) {
			throw duckdb::OutOfRangeException("read_icechunk point id exceeds 1024 bytes");
		}
		if (!CheckedAddU64(total_id_bytes, id_len, total_id_bytes) ||
		    total_id_bytes > PER_SCAN_MAX_POINT_ID_BYTES) {
			throw duckdb::OutOfRangeException("read_icechunk total point id bytes exceed 4 MiB");
		}
		const double lat = duckdb::DoubleValue::Get(fields[1]);
		const double lon = duckdb::DoubleValue::Get(fields[2]);
		if (!std::isfinite(lat) || lat < -90.0 || lat > 90.0) {
			throw duckdb::InvalidInputException("read_icechunk point latitude must be finite and within [-90, 90]");
		}
		if (!std::isfinite(lon) || lon < -180.0 || lon >= 180.0) {
			throw duckdb::InvalidInputException(
			    "read_icechunk point longitude must be finite and within [-180, 180)");
		}
	}
	for (const auto &entry : entries) {
		const auto &id_str = duckdb::StringValue::Get(duckdb::StructValue::GetChildren(entry)[0]);
		if (!seen_ids.insert(id_str).second) {
			throw duckdb::BinderException("read_icechunk point ids must be unique");
		}
	}
	std::vector<BoundRequest::PointEntry> out;
	out.reserve(entries.size());
	for (const auto &entry : entries) {
		const auto &fields = duckdb::StructValue::GetChildren(entry);
		BoundRequest::PointEntry pt;
		pt.id = duckdb::StringValue::Get(fields[0]);
		pt.latitude = duckdb::DoubleValue::Get(fields[1]);
		pt.longitude = duckdb::DoubleValue::Get(fields[2]);
		out.push_back(std::move(pt));
	}
	return out;
}

} // namespace

// `read_icechunk(source, catalog_url := ?, snapshot_id := ?, statistic := ?, variable := ? | variables := ?,
// init_time := , min_lead_hours := 0, lead_hours := , <point | bbox | points>, match := ?)`.
//
// Binding is offline: it validates parameter shapes first, then checks
// external-access permission (the shared scan shell re-checks in init_global),
// and stores an immutable copy of the request.
static duckdb::unique_ptr<duckdb::FunctionData> ReadBind(duckdb::ClientContext &context,
                                                         duckdb::TableFunctionBindInput &input,
                                                         duckdb::vector<duckdb::LogicalType> &return_types,
                                                         ColumnNames &names) {
	DuckIceRequest request;
	std::memset(&request, 0, sizeof(request));
	request.abi = DUCKICE_ABI_VERSION;
	request.size = sizeof(DuckIceRequest);

	const duckdb::Value *lat = GetNamedParam(input, "latitude");
	const duckdb::Value *lon = GetNamedParam(input, "longitude");
	const duckdb::Value *bbox = GetNamedParam(input, "bbox");
	const duckdb::Value *points = GetNamedParam(input, "points");
	const int64_t selections = (lat || lon ? 1 : 0) + (bbox ? 1 : 0) + (points ? 1 : 0);
	if (selections != 1) {
		throw duckdb::BinderException(
		    "read_icechunk requires exactly one spatial selection: latitude/longitude, bbox, or points");
	}
	const auto schema = points ? ReadSchema::Points : ReadSchema::PointOrBbox;
	SharedReadParams shared = ParseSharedReadParams("read_icechunk", input, request, schema);

	std::vector<BoundRequest::PointEntry> parsed_points;
	if (lat || lon) {
		if (!lat || !lon || lat->IsNull() || lon->IsNull()) {
			throw duckdb::BinderException("read_icechunk latitude and longitude must be given together");
		}
		request.op = DUCKICE_OP_POINT;
		request.xy[0] = duckdb::DoubleValue::Get(lon->DefaultCastAs(duckdb::LogicalType::DOUBLE));
		request.xy[1] = duckdb::DoubleValue::Get(lat->DefaultCastAs(duckdb::LogicalType::DOUBLE));
		ParseMatchFlag("read_icechunk", input, request, /*default_nearest=*/false, /*allow_match=*/true);
	} else if (bbox) {
		if (bbox->IsNull()) {
			throw duckdb::BinderException("read_icechunk bbox must not be NULL");
		}
		const auto &children = duckdb::ListValue::GetChildren(*bbox);
		if (children.size() != 4) {
			throw duckdb::BinderException("read_icechunk bbox must have four values [west, south, east, north]");
		}
		for (idx_t i = 0; i < 4; i++) {
			if (children[i].IsNull()) {
				throw duckdb::BinderException("read_icechunk bbox values must not be NULL");
			}
			request.xy[i] = duckdb::DoubleValue::Get(children[i].DefaultCastAs(duckdb::LogicalType::DOUBLE));
		}
		request.op = DUCKICE_OP_BBOX;
		ParseMatchFlag("read_icechunk", input, request, /*default_nearest=*/false, /*allow_match=*/false);
	} else {
		parsed_points = ParsePointsPreflight(*points);
		request.op = DUCKICE_OP_POINTS;
		ParseMatchFlag("read_icechunk", input, request, /*default_nearest=*/true, /*allow_match=*/true);
	}

	RequireExternalAccess(context);

	auto bound = std::make_unique<BoundRequest>(request);
	bound->points = std::move(parsed_points);
	FinishReadBind(*bound, std::move(shared), schema, return_types, names);
	uint64_t var_start = 0, var_count = 0;
	ComputeVarColumnRange(*bound, schema, var_start, var_count);
	return duckdb::make_uniq<ScanBindData>(std::move(bound), "read_icechunk", /*projection_pushdown=*/true,
	                                       var_start, var_count);
}

// T035: `read_icechunk_regions(source, regions := STRUCT(id VARCHAR, wkb BLOB)[],
// region_crs := 'grid_lonlat', method := 'points', <shared named parameters>)`.
//
// The host validates all parameters and runs the full read-only geometry input
// budget preflight before copying any region payloads or checking permissions.
static duckdb::unique_ptr<duckdb::FunctionData> RegionsBind(duckdb::ClientContext &context,
                                                            duckdb::TableFunctionBindInput &input,
                                                            duckdb::vector<duckdb::LogicalType> &return_types,
                                                            ColumnNames &names) {
	DuckIceRequest request;
	std::memset(&request, 0, sizeof(request));
	request.abi = DUCKICE_ABI_VERSION;
	request.size = sizeof(DuckIceRequest);
	request.op = DUCKICE_OP_REGIONS;
	SharedReadParams shared = ParseSharedReadParams("read_icechunk_regions", input, request, ReadSchema::Regions);

	if (GetNamedParam(input, "latitude") || GetNamedParam(input, "longitude") || GetNamedParam(input, "bbox")) {
		throw duckdb::BinderException("read_icechunk_regions does not accept latitude/longitude or bbox");
	}
	const duckdb::Value *regions = GetNamedParam(input, "regions");
	if (!regions || regions->IsNull()) {
		throw duckdb::BinderException("read_icechunk_regions requires regions");
	}
	const duckdb::Value *crs = GetNamedParam(input, "region_crs");
	if (!crs || crs->IsNull() ||
	    duckdb::StringValue::Get(crs->DefaultCastAs(duckdb::LogicalType::VARCHAR)) != "grid_lonlat") {
		throw duckdb::BinderException("read_icechunk_regions requires region_crs = 'grid_lonlat'");
	}
	if (const duckdb::Value *method = GetNamedParam(input, "method")) {
		if (method->IsNull()) {
			throw duckdb::BinderException("read_icechunk_regions: explicit NULL is not allowed for method");
		}
		if (duckdb::StringValue::Get(method->DefaultCastAs(duckdb::LogicalType::VARCHAR)) != "points") {
			throw duckdb::BinderException("read_icechunk_regions only supports method = 'points'");
		}
	}
	const auto &list_type = regions->type();
	if (list_type.id() != duckdb::LogicalTypeId::LIST ||
	    duckdb::ListType::GetChildType(list_type).id() != duckdb::LogicalTypeId::STRUCT) {
		throw duckdb::BinderException("read_icechunk_regions regions must be a list of STRUCT(id VARCHAR, wkb BLOB)");
	}
	const auto &struct_type = duckdb::ListType::GetChildType(list_type);
	const auto &children = duckdb::StructType::GetChildTypes(struct_type);
	if (children.size() != 2 || children[0].second != duckdb::LogicalType::VARCHAR ||
	    children[1].second != duckdb::LogicalType::BLOB) {
		throw duckdb::BinderException("read_icechunk_regions regions must be STRUCT(id VARCHAR, wkb BLOB)");
	}
	const auto &entries = duckdb::ListValue::GetChildren(*regions);
	if (entries.empty() || entries.size() > 4096) {
		throw duckdb::BinderException("read_icechunk_regions requires between 1 and 4096 regions");
	}

	// Pass 1 (pre-copy): validate non-NULL elements/fields, case-sensitive unique
	// non-blank IDs, and raw WKB/base-B byte budgets before allocating copies.
	uint64_t total_wkb = 0;
	uint64_t raw_base_b = 0;
	std::unordered_set<std::string_view> seen_ids;
	seen_ids.reserve(entries.size());
	for (const auto &entry : entries) {
		if (entry.IsNull()) {
			throw duckdb::BinderException("read_icechunk_regions region elements must not be NULL");
		}
		const auto &fields = duckdb::StructValue::GetChildren(entry);
		if (fields[0].IsNull() || fields[1].IsNull()) {
			throw duckdb::BinderException("read_icechunk_regions region id and wkb must not be NULL");
		}
		const auto &id_str = duckdb::StringValue::Get(fields[0]);
		if (id_str.empty() || id_str.find_first_not_of(" \t\r\n") == std::string::npos) {
			throw duckdb::BinderException("read_icechunk_regions region ids must be non-blank");
		}
		const auto raw = fields[1].GetValueUnsafe<duckdb::string_t>();
		const uint64_t wkb_len = static_cast<uint64_t>(raw.GetSize());
		if (wkb_len > PER_REGION_MAX_WKB_BYTES) {
			throw duckdb::OutOfRangeException("read_icechunk_regions region WKB exceeds 1 MiB");
		}
		if (!CheckedAddU64(total_wkb, wkb_len, total_wkb) || total_wkb > PER_SCAN_MAX_WKB_BYTES) {
			throw duckdb::OutOfRangeException("read_icechunk_regions total WKB exceeds 16 MiB");
		}
		uint64_t sum_len = 0;
		uint64_t doubled = 0;
		uint64_t base_entry = 0;
		if (!CheckedAddU64(static_cast<uint64_t>(id_str.size()), wkb_len, sum_len) ||
		    !CheckedMulU64(sum_len, 2ULL, doubled) || !CheckedAddU64(doubled, 128ULL, base_entry) ||
		    !CheckedAddU64(raw_base_b, base_entry, raw_base_b) || raw_base_b > PER_SCAN_MAX_BUDGET_B) {
			throw duckdb::OutOfRangeException("read_icechunk_regions geometry input budget B exceeds 64 MiB");
		}
	}

	// Pass 2 (pre-copy): check ID uniqueness on borrowed strings and use a
	// read-only WKB cursor to check counts, per-region G and total B.
	uint64_t total_pairs = 0;
	uint64_t total_budget_b = 0;
	for (const auto &entry : entries) {
		const auto &fields = duckdb::StructValue::GetChildren(entry);
		const auto &id_str = duckdb::StringValue::Get(fields[0]);
		if (!seen_ids.insert(id_str).second) {
			throw duckdb::BinderException("read_icechunk_regions region ids must be unique");
		}
		const auto raw = fields[1].GetValueUnsafe<duckdb::string_t>();
		const uint64_t wkb_len = static_cast<uint64_t>(raw.GetSize());
		WkbCounts counts = CountWkbReadOnly(reinterpret_cast<const uint8_t *>(raw.GetData()), raw.GetSize());
		if (counts.pairs > PER_REGION_MAX_PAIRS) {
			throw duckdb::OutOfRangeException("read_icechunk_regions region coordinate pairs exceed 65,536");
		}
		uint64_t g_pairs = 0, g_rings = 0, g_polys = 0, g_tmp = 0, g_bytes = 0;
		if (!CheckedMulU64(counts.pairs, 24ULL, g_pairs) || !CheckedMulU64(counts.rings, 64ULL, g_rings) ||
		    !CheckedMulU64(counts.polygons, 128ULL, g_polys) || !CheckedAddU64(g_pairs, g_rings, g_tmp) ||
		    !CheckedAddU64(g_tmp, g_polys, g_bytes) || g_bytes > PER_REGION_MAX_G_BYTES) {
			throw duckdb::OutOfRangeException("read_icechunk_regions region preprocessing estimate G exceeds 2 MiB");
		}
		if (!CheckedAddU64(total_pairs, counts.pairs, total_pairs) || total_pairs > PER_SCAN_MAX_PAIRS) {
			throw duckdb::OutOfRangeException("read_icechunk_regions total coordinate pairs exceed 1,048,576");
		}
		uint64_t sum_len = 0, doubled = 0, with_g = 0, entry_b = 0;
		if (!CheckedAddU64(static_cast<uint64_t>(id_str.size()), wkb_len, sum_len) ||
		    !CheckedMulU64(sum_len, 2ULL, doubled) || !CheckedAddU64(doubled, g_bytes, with_g) ||
		    !CheckedAddU64(with_g, 128ULL, entry_b) || !CheckedAddU64(total_budget_b, entry_b, total_budget_b) ||
		    total_budget_b > PER_SCAN_MAX_BUDGET_B) {
			throw duckdb::OutOfRangeException("read_icechunk_regions geometry input budget B exceeds 64 MiB");
		}
	}

	RequireExternalAccess(context);

	// Only after full preflight and permission check, copy owned payloads.
	auto bound = std::make_unique<BoundRequest>(request);
	bound->regions.reserve(entries.size());
	for (const auto &entry : entries) {
		const auto &fields = duckdb::StructValue::GetChildren(entry);
		std::string id = duckdb::StringValue::Get(fields[0]);
		const auto raw = fields[1].GetValueUnsafe<duckdb::string_t>();
		std::string wkb(raw.GetData(), raw.GetSize());
		bound->regions.emplace_back(std::move(id), std::move(wkb));
	}
	FinishReadBind(*bound, std::move(shared), ReadSchema::Regions, return_types, names);
	uint64_t var_start = 0, var_count = 0;
	ComputeVarColumnRange(*bound, ReadSchema::Regions, var_start, var_count);
	return duckdb::make_uniq<ScanBindData>(std::move(bound), "read_icechunk_regions",
	                                       /*projection_pushdown=*/true, var_start, var_count);
}

// T042: `icechunk_catalog(catalog_url)` and `icechunk_variables(collection_id, catalog_url := )`.
// Binding validates arguments offline first, then checks external-access permission.
static duckdb::unique_ptr<duckdb::FunctionData> CatalogBind(duckdb::ClientContext &context,
                                                            duckdb::TableFunctionBindInput &input,
                                                            duckdb::vector<duckdb::LogicalType> &return_types,
                                                            ColumnNames &names) {
	if (input.inputs.size() != 1 || input.inputs[0].type() != duckdb::LogicalType::VARCHAR ||
	    input.inputs[0].IsNull()) {
		throw duckdb::BinderException("icechunk_catalog requires exactly one VARCHAR catalog_url");
	}
	std::string catalog_url = duckdb::StringValue::Get(input.inputs[0]);
	ValidateSource("icechunk_catalog", catalog_url);
	RequireExternalAccess(context);
	DuckIceRequest request;
	std::memset(&request, 0, sizeof(request));
	request.abi = DUCKICE_ABI_VERSION;
	request.size = sizeof(DuckIceRequest);
	request.op = DUCKICE_OP_CATALOG;
	auto bound = std::make_unique<BoundRequest>(request);
	bound->catalog_url = std::move(catalog_url);
	bound->RebindPointers();
	return_types = {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
	                duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
	                duckdb::LogicalType::VARCHAR, duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
	                duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR};
	names = {"catalog_url", "collection_id", "version", "title", "repo_uri", "license",
	         "grid_hint",   "time_axes",     "status",  "reason"};
	return duckdb::make_uniq<ScanBindData>(std::move(bound), "icechunk_catalog");
}

static duckdb::unique_ptr<duckdb::FunctionData> VariablesBind(duckdb::ClientContext &context,
                                                              duckdb::TableFunctionBindInput &input,
                                                              duckdb::vector<duckdb::LogicalType> &return_types,
                                                              ColumnNames &names) {
	if (input.inputs.size() != 1 || input.inputs[0].type() != duckdb::LogicalType::VARCHAR ||
	    input.inputs[0].IsNull()) {
		throw duckdb::BinderException("icechunk_variables requires exactly one VARCHAR collection_id");
	}
	auto catalog = input.named_parameters.find("catalog_url");
	if (catalog == input.named_parameters.end() || catalog->second.IsNull()) {
		throw duckdb::BinderException("icechunk_variables requires catalog_url");
	}
	std::string collection_id = duckdb::StringValue::Get(input.inputs[0]);
	std::string catalog_url = duckdb::StringValue::Get(catalog->second.DefaultCastAs(duckdb::LogicalType::VARCHAR));
	ValidateSource("icechunk_variables", collection_id, &catalog_url);
	RequireExternalAccess(context);
	DuckIceRequest request;
	std::memset(&request, 0, sizeof(request));
	request.abi = DUCKICE_ABI_VERSION;
	request.size = sizeof(DuckIceRequest);
	request.op = DUCKICE_OP_VARIABLES;
	request.flags = DUCKICE_FLAG_COLLECTION_ID;
	auto bound = std::make_unique<BoundRequest>(request);
	bound->source = std::move(collection_id);
	bound->catalog_url = std::move(catalog_url);
	bound->RebindPointers();
	return_types = {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
	                duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR};
	names = {"variable", "dimensions", "units", "status", "reason"};
	return duckdb::make_uniq<ScanBindData>(std::move(bound), "icechunk_variables");
}

using ReadOptions = duckdb::vector<std::pair<const char *, duckdb::LogicalType>>;

static void DeclareReadOptions(duckdb::TableFunction &function, const ReadOptions &options) {
#ifdef DUCKICE_DUCKDB_V2
	// Typed kwargs pass only supplied options to the bind callback. It must
	// distinguish omitted values from explicit SQL NULLs.
	function.GetSignature().WithTypedKwargs("options", [&](duckdb::TypedKwargs &kwargs) {
		for (const auto &[name, type] : options) {
			kwargs.Add(name, type);
		}
	});
#else
	for (const auto &[name, type] : options) {
		function.named_parameters[name] = type;
	}
#endif
}

struct PointsInOutGlobalState : public duckdb::GlobalTableFunctionState {
	std::vector<BoundRequest::PointEntry> collected_points;
	std::unordered_set<std::string> seen_ids;
	uint64_t total_id_bytes = 0;
	DuckIceScan *scan = nullptr;
	const DuckIceBatch *batch = nullptr;
	idx_t cursor = 0;
	bool started = false;
	bool finished = false;

	~PointsInOutGlobalState() override {
		if (scan) {
			AbiCancel(scan);
			ReleaseBatch();
			AbiClose(scan);
			scan = nullptr;
		}
	}

	void ReleaseBatch() {
		if (batch && scan) {
			AbiReleaseBatch(scan, batch);
		}
		batch = nullptr;
	}

	void Fail(uint32_t code, DuckIceError *error) {
		finished = true;
		ReleaseBatch();
		std::string message;
		uint32_t err_code = code;
		if (error) {
			err_code = error->code;
			message = ErrorText(error);
			AbiFreeError(error);
		}
		throw ErrorToException(err_code, message);
	}

	idx_t MaxThreads() const override {
		return 1;
	}
};

static duckdb::unique_ptr<duckdb::FunctionData> PointsTableBind(duckdb::ClientContext &context,
                                                                duckdb::TableFunctionBindInput &input,
                                                                duckdb::vector<duckdb::LogicalType> &return_types,
                                                                ColumnNames &names) {
	if (input.inputs.size() != 2 || input.inputs[0].type() != duckdb::LogicalType::VARCHAR ||
	    input.inputs[0].IsNull()) {
		throw duckdb::BinderException(
		    "read_icechunk_points requires (source VARCHAR, points_table TABLE(id VARCHAR, latitude DOUBLE, longitude DOUBLE))");
	}
	if (input.input_table_types.size() != 3 || input.input_table_types[0] != duckdb::LogicalType::VARCHAR ||
	    input.input_table_types[1] != duckdb::LogicalType::DOUBLE ||
	    input.input_table_types[2] != duckdb::LogicalType::DOUBLE) {
		throw duckdb::BinderException(
		    "read_icechunk_points input table must have exactly 3 columns: (VARCHAR, DOUBLE, DOUBLE)");
	}
	DuckIceRequest request;
	std::memset(&request, 0, sizeof(request));
	request.abi = DUCKICE_ABI_VERSION;
	request.size = sizeof(DuckIceRequest);
	request.op = DUCKICE_OP_POINTS;
	SharedReadParams shared = ParseSharedReadParams("read_icechunk_points", input, request, ReadSchema::Points);
	ParseMatchFlag("read_icechunk_points", input, request, /*default_nearest=*/true, /*allow_match=*/true);
	RequireExternalAccess(context);
	auto bound = std::make_unique<BoundRequest>(request);
	FinishReadBind(*bound, std::move(shared), ReadSchema::Points, return_types, names);
	return duckdb::make_uniq<ScanBindData>(std::move(bound), "read_icechunk_points");
}

static duckdb::unique_ptr<duckdb::GlobalTableFunctionState> PointsTableInitGlobal(duckdb::ClientContext &context,
                                                                                  duckdb::TableFunctionInitInput &) {
	RequireExternalAccess(context);
	return duckdb::make_uniq<PointsInOutGlobalState>();
}

static duckdb::unique_ptr<duckdb::LocalTableFunctionState> PointsTableInitLocal(duckdb::ExecutionContext &,
                                                                                duckdb::TableFunctionInitInput &,
                                                                                duckdb::GlobalTableFunctionState *) {
	return duckdb::make_uniq<ScanLocalState>();
}

static duckdb::OperatorResultType PointsTableInOut(duckdb::ExecutionContext &, duckdb::TableFunctionInput &data,
                                                   duckdb::DataChunk &input, duckdb::DataChunk &output) {
	auto &state = data.global_state->Cast<PointsInOutGlobalState>();
	const idx_t rows = input.size();
	for (idx_t r = 0; r < rows; r++) {
		if (state.collected_points.size() >= MAX_POINTS) {
			throw duckdb::OutOfRangeException("read_icechunk_points exceeds the maximum of 4096 points");
		}
		duckdb::Value v_id = input.data[0].GetValue(r);
		duckdb::Value v_lat = input.data[1].GetValue(r);
		duckdb::Value v_lon = input.data[2].GetValue(r);
		if (v_id.IsNull() || v_lat.IsNull() || v_lon.IsNull()) {
			throw duckdb::BinderException("read_icechunk_points id, latitude, and longitude must not be NULL");
		}
		std::string id = duckdb::StringValue::Get(v_id);
		if (duckice_validate_point_id(BorrowBytes(id)) != 0) {
			throw duckdb::BinderException("read_icechunk_points point ids must be non-blank");
		}
		const uint64_t id_len = static_cast<uint64_t>(id.size());
		if (id_len > PER_POINT_MAX_ID_BYTES) {
			throw duckdb::OutOfRangeException("read_icechunk_points point id exceeds 1024 bytes");
		}
		if (!CheckedAddU64(state.total_id_bytes, id_len, state.total_id_bytes) ||
		    state.total_id_bytes > PER_SCAN_MAX_POINT_ID_BYTES) {
			throw duckdb::OutOfRangeException("read_icechunk_points total point id bytes exceed 4 MiB");
		}
		const double lat = duckdb::DoubleValue::Get(v_lat);
		const double lon = duckdb::DoubleValue::Get(v_lon);
		if (!std::isfinite(lat) || lat < -90.0 || lat > 90.0) {
			throw duckdb::InvalidInputException(
			    "read_icechunk_points point latitude must be finite and within [-90, 90]");
		}
		if (!std::isfinite(lon) || lon < -180.0 || lon >= 180.0) {
			throw duckdb::InvalidInputException(
			    "read_icechunk_points point longitude must be finite and within [-180, 180)");
		}
		if (!state.seen_ids.insert(id).second) {
			throw duckdb::BinderException("read_icechunk_points point ids must be unique");
		}
		BoundRequest::PointEntry pt;
		pt.id = std::move(id);
		pt.latitude = lat;
		pt.longitude = lon;
		state.collected_points.push_back(std::move(pt));
	}
	SetOutputCardinality(output, 0);
	return duckdb::OperatorResultType::NEED_MORE_INPUT;
}

static duckdb::OperatorFinalizeResultType PointsTableFinalize(duckdb::ExecutionContext &exec_ctx,
                                                              duckdb::TableFunctionInput &data,
                                                              duckdb::DataChunk &output) {
	auto &state = data.global_state->Cast<PointsInOutGlobalState>();
	const auto &bind = data.bind_data->Cast<ScanBindData>();
	if (state.finished) {
		SetOutputCardinality(output, 0);
		return duckdb::OperatorFinalizeResultType::FINISHED;
	}
	if (!state.started) {
		if (state.collected_points.empty()) {
			throw duckdb::BinderException("read_icechunk_points requires between 1 and 4096 points");
		}
		RequireExternalAccess(exec_ctx.client);
		auto req_copy = bind.request->Copy();
		req_copy->points = std::move(state.collected_points);
		req_copy->RebindPointers();
		DuckIceRequest req = req_copy->Abi();
		std::string cache_dir_storage;
		ApplyLiveCacheOptions(exec_ctx.client, req, cache_dir_storage);
		ApplyLiveTransportOptions(exec_ctx.client, req);
		auto &runtime = RuntimeHandle::Get(exec_ctx.client);
		state.scan = runtime.Start(req);
		state.started = true;
	}
	for (;;) {
		if (IsInterrupted(exec_ctx.client)) {
			AbiCancel(state.scan);
			state.ReleaseBatch();
			state.finished = true;
			SetOutputCardinality(output, 0);
			return duckdb::OperatorFinalizeResultType::FINISHED;
		}
		if (state.batch) {
			const auto rows = duckdb::NumericCast<idx_t>(state.batch->rows);
			const auto count = duckdb::MinValue<idx_t>(rows - state.cursor, STANDARD_VECTOR_SIZE);
			if (count != 0) {
				CopyBatchSegment(*state.batch, output, state.cursor, count, bind.request->statistic, nullptr);
				state.cursor += count;
			}
			if (state.cursor == rows) {
				state.ReleaseBatch();
				state.cursor = 0;
			}
			if (count != 0) {
				return duckdb::OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
			}
		}
		const DuckIceBatch *batch = nullptr;
		DuckIceError *error = nullptr;
		uint32_t status = AbiNext(state.scan, 50, &batch, &error);
		switch (status) {
		case DUCKICE_STATUS_PENDING:
			continue;
		case DUCKICE_STATUS_BATCH:
			state.batch = batch;
			continue;
		case DUCKICE_STATUS_END:
			state.ReleaseBatch();
			state.finished = true;
			SetOutputCardinality(output, 0);
			return duckdb::OperatorFinalizeResultType::FINISHED;
		case DUCKICE_STATUS_ERROR:
		default:
			state.Fail(DUCKICE_ERROR_INTERNAL, error);
			return duckdb::OperatorFinalizeResultType::FINISHED;
		}
	}
}

static void RegisterReadFunctions(duckdb::ExtensionLoader &loader) {
	using duckdb::LogicalType;
	auto catalog = MakeScanFunction("icechunk_catalog", {LogicalType::VARCHAR}, CatalogBind);
	loader.RegisterFunction(catalog);
	auto variables = MakeScanFunction("icechunk_variables", {LogicalType::VARCHAR}, VariablesBind);
	DeclareReadOptions(variables, {{"catalog_url", LogicalType::VARCHAR}});
	loader.RegisterFunction(variables);

	const ReadOptions shared = {{"catalog_url", LogicalType::VARCHAR},
	                            {"snapshot_id", LogicalType::VARCHAR},
	                            {"statistic", LogicalType::VARCHAR},
	                            {"statistics", LogicalType::LIST(LogicalType::VARCHAR)},
	                            {"variable", LogicalType::VARCHAR},
	                            {"variables", LogicalType::LIST(LogicalType::VARCHAR)},
	                            {"init_time", LogicalType::TIMESTAMP_TZ},
	                            {"min_lead_hours", LogicalType::ANY},
	                            {"lead_hours", LogicalType::ANY},
	                            {"execution_timeout_sec", LogicalType::BIGINT}};

	auto read = MakeScanFunction("read_icechunk", {LogicalType::VARCHAR}, ReadBind, /*projection_pushdown=*/true);
	auto point_type = LogicalType::STRUCT(
	    {{"id", LogicalType::VARCHAR}, {"latitude", LogicalType::DOUBLE}, {"longitude", LogicalType::DOUBLE}});
	auto read_options = shared;
	read_options.insert(read_options.end(), {{"latitude", LogicalType::DOUBLE},
	                                        {"longitude", LogicalType::DOUBLE},
	                                        {"bbox", LogicalType::LIST(LogicalType::DOUBLE)},
	                                        {"points", LogicalType::LIST(point_type)},
	                                        {"match", LogicalType::VARCHAR}});
	DeclareReadOptions(read, read_options);
	loader.RegisterFunction(read);

	auto regions =
	    MakeScanFunction("read_icechunk_regions", {LogicalType::VARCHAR}, RegionsBind, /*projection_pushdown=*/true);
	auto region_options = shared;
	auto region_type = LogicalType::STRUCT({{"id", LogicalType::VARCHAR}, {"wkb", LogicalType::BLOB}});
	region_options.insert(region_options.end(), {{"regions", LogicalType::LIST(region_type)},
	                                            {"region_crs", LogicalType::VARCHAR},
	                                            {"method", LogicalType::VARCHAR}});
	DeclareReadOptions(regions, region_options);
	loader.RegisterFunction(regions);

	duckdb::TableFunction points_tbl("read_icechunk_points", {LogicalType::VARCHAR, LogicalType::TABLE}, nullptr,
	                                 PointsTableBind, PointsTableInitGlobal, PointsTableInitLocal);
	points_tbl.in_out_function = PointsTableInOut;
	points_tbl.in_out_function_final = PointsTableFinalize;
	points_tbl.projection_pushdown = false;
	points_tbl.filter_pushdown = false;
	auto points_options = shared;
	points_options.push_back({"match", LogicalType::VARCHAR});
	DeclareReadOptions(points_tbl, points_options);
	loader.RegisterFunction(points_tbl);
}

#ifdef DUCKICE_TESTING
// T012: the M0 probes. Both go through the same scan shell as production reads
// (bind checks permission, init_global re-checks it and starts the Rust scan).
static duckdb::unique_ptr<duckdb::FunctionData> ProbeBind(duckdb::ClientContext &context,
                                                           duckdb::TableFunctionBindInput &input,
                                                           duckdb::vector<duckdb::LogicalType> &return_types,
                                                           ColumnNames &names) {
	RequireExternalAccess(context);
	if (input.inputs.size() != 1) {
		throw duckdb::BinderException("DuckIce probe takes exactly one argument");
	}
	auto &value = input.inputs[0];
	DuckIceRequest request;
	std::memset(&request, 0, sizeof(request));
	request.abi = DUCKICE_ABI_VERSION;
	request.size = sizeof(DuckIceRequest);
	std::string source;
	std::string wkb;
	if (value.IsNull()) {
		throw duckdb::BinderException("DuckIce probe argument must not be NULL");
	}
	if (value.type() == duckdb::LogicalType::VARCHAR) {
		source = duckdb::StringValue::Get(value);
		request.op = DUCKICE_OP_TEST_HTTPS;
	} else if (value.type() == duckdb::LogicalType::BLOB) {
		// A BLOB Value holds raw bytes in its string_t; the unsafe getter exposes
		// them without the escaped rendering that GetValue<string> applies.
		const duckdb::string_t raw = value.GetValueUnsafe<duckdb::string_t>();
		wkb.assign(raw.GetData(), raw.GetSize());
		request.op = DUCKICE_OP_TEST_GEOS;
	} else {
		throw duckdb::BinderException("DuckIce probe expects a VARCHAR URL or a BLOB WKB");
	}
	request.source.ptr = source.empty() ? nullptr : reinterpret_cast<const uint8_t *>(source.data());
	request.source.len = source.size();
	DuckIceRegion region;
	std::memset(&region, 0, sizeof(region));
	region.id.ptr = reinterpret_cast<const uint8_t *>("probe");
	region.id.len = 5;
	region.wkb.ptr = wkb.empty() ? nullptr : reinterpret_cast<const uint8_t *>(wkb.data());
	region.wkb.len = wkb.size();
	request.regions = wkb.empty() ? nullptr : &region;
	request.region_count = wkb.empty() ? 0 : 1;
	// BoundRequest deep-copies every byte field before `source`/`wkb` go out of scope.
	auto bound = std::make_unique<BoundRequest>(request);
	return_types.push_back(duckdb::LogicalType::VARCHAR);
	names.push_back(request.op == DUCKICE_OP_TEST_HTTPS ? "marker" : "result");
	return duckdb::make_uniq<ScanBindData>(std::move(bound), "duckice_test_probe");
}

// T006/T012: `duckice_test_host()` produces the fixed host-copy acceptance
// contract of test/sql/host.test. Rows are built as DuckDB Values so nested
// STRUCT/LIST/BLOB NULL semantics are exact, then delivered in 2048-row
// chunks (2048 + 2048 + 7) so vector boundaries are crossed.
struct HostTestGlobalState : public duckdb::GlobalTableFunctionState {
	idx_t next_row = 0;
	// Column-oriented rows so each output column is filled without a STRUCT cast.
	duckdb::vector<duckdb::Value> row_id, event_time, numbers, nested, wkb, long_text, labels;
};

static std::string Repeat(const char *unit, idx_t times) {
	std::string out;
	for (idx_t i = 0; i < times; i++) {
		out += unit;
	}
	return out;
}

// Decode a hex string into a BLOB value (little-endian WKB points in host.test).
// `Value::BLOB(const string&)` interprets `\x..` escapes, so build from raw bytes.
static duckdb::Value HexBlob(const char *hex) {
	std::string bytes;
	auto nib = [](char c) -> unsigned {
		if (c >= '0' && c <= '9') {
			return unsigned(c - '0');
		}
		return unsigned((c | 32) - 'a' + 10);
	};
	for (const char *p = hex; p[0] && p[1]; p += 2) {
		bytes.push_back(static_cast<char>((nib(p[0]) << 4) | nib(p[1])));
	}
	return duckdb::Value::BLOB(reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size());
}

static duckdb::Value WkbPoint(double x, double y) {
	std::string bytes;
	bytes.push_back(1);
	const uint32_t type = 1;
	bytes.append(reinterpret_cast<const char *>(&type), 4);
	bytes.append(reinterpret_cast<const char *>(&x), 8);
	bytes.append(reinterpret_cast<const char *>(&y), 8);
	return duckdb::Value::BLOB(reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size());
}

static const duckdb::LogicalType &NestedType() {
	static duckdb::LogicalType type = duckdb::LogicalType::STRUCT(
	    {{"label", duckdb::LogicalType::VARCHAR},
	     {"numeric_values", duckdb::LogicalType::LIST(duckdb::LogicalType::DOUBLE)},
	     {"payload", duckdb::LogicalType::BLOB}});
	return type;
}

// A default-constructed Value is a SQLNULL; children of typed lists need a
// NULL of the *child's* type so no cast is involved when the list is built.
static duckdb::Value NullValue(const duckdb::LogicalType &type) {
	duckdb::Value v(type);
	return v;
}

static duckdb::vector<duckdb::Value> Doubles(std::initializer_list<double> values) {
	duckdb::vector<duckdb::Value> out;
	for (double v : values) {
		out.push_back(duckdb::Value::DOUBLE(v));
	}
	return out;
}

static duckdb::vector<duckdb::Value> Strings(std::initializer_list<const char *> values) {
	duckdb::vector<duckdb::Value> out;
	for (const char *v : values) {
		out.push_back(v ? duckdb::Value(v) : NullValue(duckdb::LogicalType::VARCHAR));
	}
	return out;
}

static duckdb::Value Nested(const std::string &label, duckdb::vector<duckdb::Value> numeric_values,
                            duckdb::Value payload) {
	duckdb::vector<duckdb::Value> values;
	values.push_back(duckdb::Value(label));
	values.push_back(duckdb::Value::LIST(duckdb::LogicalType::DOUBLE, std::move(numeric_values)));
	values.push_back(std::move(payload));
	return duckdb::Value::STRUCT(NestedType(), std::move(values));
}

static void BuildHostTestRows(HostTestGlobalState &state) {
	using duckdb::Value;
	const duckdb::LogicalType double_elem = duckdb::LogicalType::DOUBLE;
	const duckdb::LogicalType varchar_elem = duckdb::LogicalType::VARCHAR;
	const Value payload_point = HexBlob("01010000000000000000000CC00000000000002040");
	const Value null_double = NullValue(duckdb::LogicalType::DOUBLE);
	for (idx_t r = 0; r < 4103; r++) {
		state.row_id.push_back(Value::BIGINT(static_cast<int64_t>(r)));
		state.event_time.push_back(r == 2047 ? NullValue(duckdb::LogicalType::TIMESTAMP_TZ)
		                                     : Value::TIMESTAMPTZ(duckdb::timestamp_tz_t(1735689600000000LL + static_cast<int64_t>(r) * 1000000LL)));
		Value numbers;
		Value nested;
		Value wkb;
		Value long_text;
		Value labels;
		switch (r) {
		case 0:
			numbers = Value::LIST(double_elem, duckdb::vector<Value>{Value::DOUBLE(1.25), null_double, Value::DOUBLE(3.5)});
			nested = Nested("nested zero row", duckdb::vector<Value>{Value::DOUBLE(10.0), null_double, Value::DOUBLE(20.0)}, payload_point);
			wkb = HexBlob("0101000000000000000000F03F0000000000000040");
			long_text = Value("sentinel zero text");
			labels = Value::LIST(varchar_elem, Strings({"zero first", nullptr, ""}));
			break;
		case 2047:
			numbers = NullValue(duckdb::LogicalType::LIST(duckdb::LogicalType::DOUBLE));
			nested = NullValue(NestedType());
			wkb = HexBlob("010100000000000000000008400000000000001040");
			long_text = Value("");
			labels = Value::LIST(varchar_elem, duckdb::vector<Value>());
			break;
		case 2048:
			numbers = Value::LIST(double_elem, duckdb::vector<Value>());
			nested = Nested("nested boundary 2048", duckdb::vector<Value>(), payload_point);
			wkb = HexBlob("010100000000000000000014400000000000001840");
			long_text = Value(Repeat("L", 5000));
			labels = NullValue(duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR));
			break;
		case 4095: {
			numbers = Value::LIST(double_elem, duckdb::vector<Value>{Value::DOUBLE(4095.25), null_double});
			nested = Nested("nested boundary 4095", duckdb::vector<Value>{Value::DOUBLE(4095.25), null_double}, payload_point);
			wkb = HexBlob("01010000000000000000001C400000000000002040");
			long_text = Value("sentinel 4095 " + Repeat("P", 3000));
			duckdb::vector<Value> items;
			items.push_back(Value("item-0"));
			items.push_back(NullValue(duckdb::LogicalType::VARCHAR));
			items.push_back(Value(""));
			for (idx_t k = 3; k <= 2049; k++) {
				items.push_back(Value("item-" + std::to_string(k)));
			}
			labels = Value::LIST(varchar_elem, std::move(items));
			break;
		}
		case 4096:
			numbers = Value::LIST(double_elem, duckdb::vector<Value>{Value::DOUBLE(4096.25)});
			nested = Nested("nested boundary 4096", duckdb::vector<Value>{Value::DOUBLE(4096.25)}, payload_point);
			wkb = HexBlob("010100000000000000000022400000000000002440");
			long_text = Value("sentinel 4096 " + Repeat("Z", 8193));
			labels = Value::LIST(varchar_elem, Strings({"after 4096 first", "after 4096 second"}));
			break;
		default:
			numbers = Value::LIST(double_elem, Doubles({static_cast<double>(r), static_cast<double>(r) + 0.5}));
			nested = Nested("nested row " + std::to_string(r), Doubles({static_cast<double>(r)}), WkbPoint(-3.5, 8.25));
			wkb = WkbPoint(0, 0);
			long_text = Value("row " + std::to_string(r) + " variable text");
			labels = Value::LIST(varchar_elem, duckdb::vector<Value>{Value("row-" + std::to_string(r)), Value("tail-" + std::to_string(r))});
			break;
		}
		state.numbers.push_back(std::move(numbers));
		state.nested.push_back(std::move(nested));
		state.wkb.push_back(std::move(wkb));
		state.long_text.push_back(std::move(long_text));
		state.labels.push_back(std::move(labels));
	}
}

static duckdb::unique_ptr<duckdb::FunctionData> HostTestBind(duckdb::ClientContext &context, duckdb::TableFunctionBindInput &input, duckdb::vector<duckdb::LogicalType> &return_types, ColumnNames &names) {
	RequireExternalAccess(context);
	if (!input.inputs.empty()) {
		throw duckdb::BinderException("duckice_test_host takes no arguments");
	}
	return_types = {duckdb::LogicalType::BIGINT, duckdb::LogicalType::TIMESTAMP_TZ, duckdb::LogicalType::LIST(duckdb::LogicalType::DOUBLE), NestedType(), duckdb::LogicalType::BLOB, duckdb::LogicalType::VARCHAR, duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)};
	names = {"row_id", "event_time", "numbers", "nested", "wkb", "long_text", "labels"};
	return duckdb::make_uniq<duckdb::TableFunctionData>();
}

static duckdb::unique_ptr<duckdb::GlobalTableFunctionState> HostTestInit(duckdb::ClientContext &context, duckdb::TableFunctionInitInput &input) {
	auto state = duckdb::make_uniq<HostTestGlobalState>();
	BuildHostTestRows(*state);
	return std::move(state);
}

static duckdb::unique_ptr<duckdb::LocalTableFunctionState> HostTestLocalInit(duckdb::ExecutionContext &context, duckdb::TableFunctionInitInput &input, duckdb::GlobalTableFunctionState *global_state) {
	return duckdb::make_uniq<duckdb::LocalTableFunctionState>();
}

static void HostTestFunction(duckdb::ClientContext &context, duckdb::TableFunctionInput &input, duckdb::DataChunk &output) {
	auto &state = input.global_state->Cast<HostTestGlobalState>();
	idx_t remaining = state.row_id.size() - state.next_row;
	if (remaining == 0) {
		SetOutputCardinality(output, 0);
		return;
	}
	idx_t count = duckdb::MinValue<idx_t>(remaining, idx_t(2048));
	SetOutputCardinality(output, count);
	const duckdb::vector<duckdb::Value> *columns[] = {&state.row_id, &state.event_time, &state.numbers,
	                                                 &state.nested,   &state.wkb,       &state.long_text, &state.labels};
	for (idx_t c = 0; c < output.ColumnCount(); c++) {
		auto &column = *columns[c];
		for (idx_t i = 0; i < count; i++) {
			output.data[c].SetValue(i, column[state.next_row + i]);
		}
	}
	state.next_row += count;
}

static void RegisterProbeFunctions(duckdb::ExtensionLoader &loader) {
	duckdb::TableFunction host("duckice_test_host", {}, HostTestFunction, HostTestBind, HostTestInit, HostTestLocalInit);
	loader.RegisterFunction(host);

	duckdb::TableFunction https = MakeScanFunction("duckice_test_https", {duckdb::LogicalType::VARCHAR}, ProbeBind);
	duckdb::TableFunction geos = MakeScanFunction("duckice_test_geos", {duckdb::LogicalType::BLOB}, ProbeBind);
	loader.RegisterFunction(https);
	loader.RegisterFunction(geos);
}
#endif

struct CacheStatsGlobalState : public duckdb::GlobalTableFunctionState {
	CacheStatsPair stats;
	bool emitted = false;
	idx_t MaxThreads() const override {
		return 1;
	}
};

static duckdb::unique_ptr<duckdb::FunctionData> CacheStatsBind(duckdb::ClientContext &,
                                                               duckdb::TableFunctionBindInput &,
                                                               duckdb::vector<duckdb::LogicalType> &return_types,
                                                               ColumnNames &names) {
	return_types = {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT,
	                duckdb::LogicalType::BIGINT,  duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT,
	                duckdb::LogicalType::BIGINT};
	names = {"scope", "entries", "bytes", "max_bytes", "hits", "misses", "evictions"};
	return duckdb::make_uniq<duckdb::TableFunctionData>();
}

static duckdb::unique_ptr<duckdb::GlobalTableFunctionState> CacheStatsInit(duckdb::ClientContext &context,
                                                                           duckdb::TableFunctionInitInput &) {
	auto state = duckdb::make_uniq<CacheStatsGlobalState>();
	uint64_t meta_bytes = 0;
	uint64_t max_bytes = 0;
	std::string cache_dir;
	ReadLiveCacheOptions(context, meta_bytes, cache_dir, max_bytes);
	state->stats = RuntimeHandle::Get(context).GetCacheStats(cache_dir, max_bytes, meta_bytes);
	return std::move(state);
}

static void CacheStatsFunction(duckdb::ClientContext &, duckdb::TableFunctionInput &input, duckdb::DataChunk &output) {
	auto &state = input.global_state->Cast<CacheStatsGlobalState>();
	if (state.emitted) {
		SetOutputCardinality(output, 0);
		return;
	}
	state.emitted = true;
	const char *scopes[2] = {"meta_memory", "local_tiles"};
	const DuckIceCacheStats *rows[2] = {&state.stats.meta, &state.stats.tiles};
	SetOutputCardinality(output, 2);
	for (idx_t r = 0; r < 2; r++) {
		output.data[0].SetValue(r, duckdb::Value(scopes[r]));
		output.data[1].SetValue(r, duckdb::Value::BIGINT(static_cast<int64_t>(rows[r]->entries)));
		output.data[2].SetValue(r, duckdb::Value::BIGINT(static_cast<int64_t>(rows[r]->bytes)));
		output.data[3].SetValue(r, duckdb::Value::BIGINT(static_cast<int64_t>(rows[r]->max_bytes)));
		output.data[4].SetValue(r, duckdb::Value::BIGINT(static_cast<int64_t>(rows[r]->hits)));
		output.data[5].SetValue(r, duckdb::Value::BIGINT(static_cast<int64_t>(rows[r]->misses)));
		output.data[6].SetValue(r, duckdb::Value::BIGINT(static_cast<int64_t>(rows[r]->evictions)));
	}
}

static void ClearCachePragma(duckdb::ClientContext &context, const duckdb::FunctionParameters &) {
	uint64_t meta_bytes = 0;
	uint64_t max_bytes = 0;
	std::string cache_dir;
	ReadLiveCacheOptions(context, meta_bytes, cache_dir, max_bytes);
	RuntimeHandle::Get(context).ClearCache(cache_dir);
}

struct RuntimeStatsGlobalState : public duckdb::GlobalTableFunctionState {
	RuntimeStatsPair stats;
	bool emitted = false;
	idx_t MaxThreads() const override {
		return 1;
	}
};

static duckdb::unique_ptr<duckdb::FunctionData> RuntimeStatsBind(duckdb::ClientContext &,
                                                                 duckdb::TableFunctionBindInput &,
                                                                 duckdb::vector<duckdb::LogicalType> &return_types,
                                                                 ColumnNames &names) {
	return_types = {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT,
	                duckdb::LogicalType::BIGINT,  duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT,
	                duckdb::LogicalType::BIGINT};
	names = {"scope",
	         "peak_in_flight_requests",
	         "request_timeout_count",
	         "request_retry_count",
	         "max_request_duration_ms",
	         "decode_wait_ms",
	         "network_read_ms"};
	return duckdb::make_uniq<duckdb::TableFunctionData>();
}

static duckdb::unique_ptr<duckdb::GlobalTableFunctionState> RuntimeStatsInit(duckdb::ClientContext &context,
                                                                             duckdb::TableFunctionInitInput &) {
	auto state = duckdb::make_uniq<RuntimeStatsGlobalState>();
	state->stats = RuntimeHandle::Get(context).GetRuntimeStats();
	return std::move(state);
}

static void RuntimeStatsFunction(duckdb::ClientContext &, duckdb::TableFunctionInput &input, duckdb::DataChunk &output) {
	auto &state = input.global_state->Cast<RuntimeStatsGlobalState>();
	if (state.emitted) {
		SetOutputCardinality(output, 0);
		return;
	}
	state.emitted = true;
	const char *scopes[2] = {"runtime", "last_query"};
	const DuckIceRuntimeStats *rows[2] = {&state.stats.runtime, &state.stats.last_query};
	auto to_i64 = [](uint64_t value) -> int64_t {
		return static_cast<int64_t>(std::min<uint64_t>(value, static_cast<uint64_t>(std::numeric_limits<int64_t>::max())));
	};
	SetOutputCardinality(output, 2);
	for (idx_t r = 0; r < 2; r++) {
		output.data[0].SetValue(r, duckdb::Value(scopes[r]));
		output.data[1].SetValue(r, duckdb::Value::BIGINT(to_i64(rows[r]->peak_in_flight_requests)));
		output.data[2].SetValue(r, duckdb::Value::BIGINT(to_i64(rows[r]->request_timeout_count)));
		output.data[3].SetValue(r, duckdb::Value::BIGINT(to_i64(rows[r]->request_retry_count)));
		output.data[4].SetValue(r, duckdb::Value::BIGINT(to_i64(rows[r]->max_request_duration_ms)));
		output.data[5].SetValue(r, duckdb::Value::BIGINT(to_i64(rows[r]->decode_wait_ms)));
		output.data[6].SetValue(r, duckdb::Value::BIGINT(to_i64(rows[r]->network_read_ms)));
	}
}

static void RegisterCacheOptionsAndFunctions(duckdb::ExtensionLoader &loader) {
	auto &config = duckdb::DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption(
	    "duckice_meta_cache_bytes",
	    "Maximum in-memory immutable metadata cache budget in bytes (0 disables caching; max 268435456).",
	    duckdb::LogicalType::UBIGINT, duckdb::Value::UBIGINT(33554432ULL), nullptr, duckdb::SetScope::GLOBAL);
	config.AddExtensionOption(
	    "duckice_cache_dir",
	    "Optional local filesystem directory for bounded .ditl spatial-tile LRU cache (empty disables disk I/O).",
	    duckdb::LogicalType::VARCHAR, duckdb::Value(""), nullptr, duckdb::SetScope::GLOBAL);
	config.AddExtensionOption(
	    "duckice_cache_max_bytes",
	    "Maximum disk budget in bytes for duckice_cache_dir (0 disables tile cache reads/writes).",
	    duckdb::LogicalType::UBIGINT, duckdb::Value::UBIGINT(2147483648ULL), nullptr, duckdb::SetScope::GLOBAL);

	duckdb::TableFunction stats_fn("duckice_cache_stats", {}, CacheStatsFunction, CacheStatsBind, CacheStatsInit);
	loader.RegisterFunction(stats_fn);
	loader.RegisterFunction(duckdb::PragmaFunction::PragmaStatement("duckice_clear_cache", ClearCachePragma));
}

static void RegisterTransportOptionsAndFunctions(duckdb::ExtensionLoader &loader) {
	auto &config = duckdb::DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption(
	    "duckice_max_in_flight_requests",
	    "Maximum concurrent HTTPS requests and WN3 layer tasks (range 1..=64).",
	    duckdb::LogicalType::UBIGINT, duckdb::Value::UBIGINT(8ULL), nullptr, duckdb::SetScope::GLOBAL);
	config.AddExtensionOption(
	    "duckice_request_timeout_sec",
	    "Per-request connect/response-header and streaming read-idle timeout in seconds (range 1..=86400).",
	    duckdb::LogicalType::UBIGINT, duckdb::Value::UBIGINT(120ULL), nullptr, duckdb::SetScope::GLOBAL);
	config.AddExtensionOption(
	    "duckice_request_max_retries",
	    "Maximum retry attempts per WN3 layer stream on transient errors (range 0..=10; forced to 0 in measurement/test builds).",
	    duckdb::LogicalType::UBIGINT, duckdb::Value::UBIGINT(2ULL), nullptr, duckdb::SetScope::GLOBAL);

	duckdb::TableFunction runtime_stats_fn("duckice_runtime_stats", {}, RuntimeStatsFunction, RuntimeStatsBind,
	                                       RuntimeStatsInit);
	loader.RegisterFunction(runtime_stats_fn);
}

static void LoadInternal(duckdb::ExtensionLoader &loader) {
	loader.SetDescription("Read-only Icechunk data access for DuckDB.");
	RegisterCacheOptionsAndFunctions(loader);
	RegisterTransportOptionsAndFunctions(loader);
	RegisterReadFunctions(loader);
#ifdef DUCKICE_TESTING
	RegisterProbeFunctions(loader);
#endif
}

} // namespace duckice

namespace duckdb {

void DuckiceExtension::Load(ExtensionLoader &loader) {
	duckice::LoadInternal(loader);
}

std::string DuckiceExtension::Name() {
	return "duckice";
}

std::string DuckiceExtension::Version() const {
#ifdef EXT_VERSION_DUCKICE
	return EXT_VERSION_DUCKICE;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(duckice, loader) {
	duckice::LoadInternal(loader);
}

} // extern "C"
