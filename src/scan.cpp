// DuckIce host layer: the C++ side of the internal C ABI.
//
// T012: the DuckDB table-function shell shared by every DuckIce scan. It
// * checks `enable_external_access` at bind time *and* again in init_global,
//   because prepared statements outlive the setting they were bound under;
// * starts one Rust scan per execution (init_global) and never in init_local;
// * copies borrowed Rust batches into DuckDB-owned vectors in segments of at
//   most STANDARD_VECTOR_SIZE, recomputing list offsets per segment;
// * polls `IsInterrupted` while `duckice_next` waits in 50 ms slices, and lets
//   the global state destructor cancel/close the Rust scan on every exit path
//   (LIMIT, downstream exception, connection close).
//
// The Rust side owns all batch memory; this file never frees it and never
// stores a host pointer inside Rust.

#include "duckice_scan.hpp"

#include "duckdb/common/constants.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/settings.hpp"
#ifdef DUCKICE_DUCKDB_V2
#include "duckdb/common/vector/list_vector.hpp"
#endif

#include <climits>
#include <cstring>

namespace duckice {
using namespace duckdb;

static constexpr idx_t WAIT_SLICE_MS = 50;
static constexpr const char *ACCESS_DENIED_MESSAGE =
    "DuckIce: external access is disabled (SET enable_external_access = true to allow network reads)";

void RequireExternalAccess(ClientContext &context) {
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		throw PermissionException(ACCESS_DENIED_MESSAGE);
	}
}

bool IsInterrupted(ClientContext &context) {
	return context.IsInterrupted();
}

//===----------------------------------------------------------------------===//
// Bind data
//===----------------------------------------------------------------------===//

ScanBindData::ScanBindData(std::unique_ptr<BoundRequest> request_p, const string &description_p,
                           bool projection_pushdown_p, uint64_t var_col_start_p, uint64_t var_col_count_p)
    : request(std::move(request_p)), description(description_p), projection_pushdown(projection_pushdown_p),
      var_col_start(var_col_start_p), var_col_count(var_col_count_p) {
}

unique_ptr<FunctionData> ScanBindData::Copy() const {
	return make_uniq<ScanBindData>(request->Copy(), description, projection_pushdown, var_col_start, var_col_count);
}

bool ScanBindData::Equals(const FunctionData &other) const {
	auto &rhs = other.Cast<ScanBindData>();
	return request->Equals(*rhs.request) && description == rhs.description &&
	       projection_pushdown == rhs.projection_pushdown && var_col_start == rhs.var_col_start &&
	       var_col_count == rhs.var_col_count;
}

bool ScanBindData::SupportStatementCache() const {
	// Every execution must re-check the permission and re-resolve the snapshot,
	// so bind data is safe to cache but the scan itself never is.
	return true;
}

//===----------------------------------------------------------------------===//
// Global state: owns the Rust runtime reference, scan handle and borrowed batch
//===----------------------------------------------------------------------===//

ScanGlobalState::ScanGlobalState(ClientContext &context, const ScanBindData &bind,
                                 const vector<column_t> &column_ids)
    : GlobalTableFunctionState() {
	// Permission is re-checked here, not trusted from bind time: the same
	// prepared statement may be executed after `enable_external_access` was
	// turned off.
	RequireExternalAccess(context);

	DuckIceRequest req = bind.request->Abi();
	std::string cache_dir_storage;
	const bool is_read_op = req.op == DUCKICE_OP_POINT || req.op == DUCKICE_OP_BBOX ||
	                        req.op == DUCKICE_OP_REGIONS || req.op == DUCKICE_OP_POINTS;
	if (is_read_op) {
		ApplyLiveCacheOptions(context, req, cache_dir_storage);
	}
#ifdef DUCKICE_TESTING
	if (req.op != DUCKICE_OP_TEST_GEOS) {
		ApplyLiveTransportOptions(context, req);
	}
#else
	ApplyLiveTransportOptions(context, req);
#endif
	if (bind.projection_pushdown && !column_ids.empty()) {
		uint64_t mask = 0;
		for (auto col_id : column_ids) {
			if (IsVirtualColumn(col_id)) {
				continue;
			}
			if (col_id >= bind.var_col_start && col_id < bind.var_col_start + bind.var_col_count) {
				mask |= (uint64_t(1) << (col_id - bind.var_col_start));
			}
		}
		req.flags |= DUCKICE_FLAG_PROJECTED_VARS;
		req.projected_var_mask = mask;
		projected_column_ids = column_ids;
	}

	auto &runtime = RuntimeHandle::Get(context);
	scan = runtime.Start(req);
	batch = nullptr;
	finished = false;
	// If the scan is already terminal when we first poll, we still need the
	// error to surface through the normal path, so nothing else happens here.
}

ScanGlobalState::~ScanGlobalState() {
	// LIMIT and exceptions may leave part of the borrowed batch unconsumed.
	if (scan) {
		AbiCancel(scan);
		ReleaseBatch();
		AbiClose(scan);
		scan = nullptr;
	}
}

void ScanGlobalState::ReleaseBatch() {
	if (batch && scan) {
		AbiReleaseBatch(scan, batch);
	}
	batch = nullptr;
}

void ScanGlobalState::Fail(uint32_t status, DuckIceError *error) {
	finished = true;
	ReleaseBatch();
	string message;
	uint32_t code = DUCKICE_ERROR_INTERNAL;
	if (error) {
		code = error->code;
		message = ErrorText(error);
		AbiFreeError(error);
	}
	throw ErrorToException(code, message);
}

//===----------------------------------------------------------------------===//
// Batch copying
//===----------------------------------------------------------------------===//

namespace {

struct ColumnView {
	const DuckIceColumn *column;
	idx_t count;
	const uint8_t *validity;
	const uint8_t *data;
	const uint64_t *offsets;
	const ColumnView *child;

	bool IsValid(idx_t row) const {
		if (!validity) {
			return true;
		}
		return (validity[row / 8] >> (row % 8)) & 1;
	}

	template <class T>
	const T *TypedData() const {
		return reinterpret_cast<const T *>(data);
	}
};

ColumnView ViewColumn(const DuckIceColumn &column) {
	ColumnView view;
	view.column = &column;
	view.count = NumericCast<idx_t>(column.count);
	view.validity = column.validity;
	view.data = column.data;
	view.offsets = column.offsets ? reinterpret_cast<const uint64_t *>(column.offsets) : nullptr;
	view.child = nullptr;
	return view;
}

// Recursively materialise the children of a column so each ColumnView has a
// stable address for the duration of the copy.
void MaterialiseViews(const DuckIceColumn &column, vector<ColumnView> &storage) {
	storage.push_back(ViewColumn(column));
	if (column.child) {
		MaterialiseViews(*column.child, storage);
		storage[storage.size() - 2].child = &storage.back();
	}
}

template <class T>
T *WritableFlatData(Vector &target) {
#ifdef DUCKICE_DUCKDB_V2
	return FlatVector::GetDataMutable<T>(target);
#else
	return FlatVector::GetData<T>(target);
#endif
}

void CopyValidity(const ColumnView &view, Vector &target, idx_t start, idx_t count) {
	if (!view.validity) {
		return;
	}
	for (idx_t i = 0; i < count; i++) {
		if (!view.IsValid(start + i)) {
			FlatVector::SetNull(target, i, true);
		}
	}
}

template <class T>
void CopyPrimitive(const ColumnView &view, Vector &target, idx_t start, idx_t count) {
	if (count > 0) {
		auto out = WritableFlatData<T>(target);
		const T *in = view.TypedData<T>();
		std::memcpy(out, in + start, count * sizeof(T));
	}
	CopyValidity(view, target, start, count);
}

void CopyVarchar(const ColumnView &view, Vector &target, idx_t start, idx_t count) {
	auto out = WritableFlatData<string_t>(target);
	const char *bytes = reinterpret_cast<const char *>(view.data);
	// Offsets are absolute into the batch buffer; they stay valid because the
	// batch is borrowed until the whole segment has been copied.
	for (idx_t i = 0; i < count; i++) {
		idx_t row = start + i;
		uint64_t begin = view.offsets[row];
		uint64_t end = view.offsets[row + 1];
		if (end < begin) {
			throw InternalException("DuckIce: malformed VARCHAR offsets in batch");
		}
		out[i] = StringVector::AddString(target, bytes + begin, NumericCast<idx_t>(end - begin));
	}
	CopyValidity(view, target, start, count);
}

// VARCHAR[]: recompute child offsets relative to this segment and copy only
// the referenced child range into DuckDB-owned memory.
void CopyVarcharList(const ColumnView &view, Vector &target, idx_t start, idx_t count) {
	if (!(view.child && view.child->column->kind == DUCKICE_COLUMN_VARCHAR)) {
		throw InternalException("DuckIce: malformed VARCHAR[] child column");
	}
	auto out = WritableFlatData<list_entry_t>(target);
	idx_t child_needed = 0;
	for (idx_t i = 0; i < count; i++) {
		idx_t row = start + i;
		uint64_t begin = view.offsets[row];
		uint64_t end = view.offsets[row + 1];
		if (end < begin || end > view.child->column->count) {
			throw InternalException("DuckIce: malformed VARCHAR[] offsets in batch");
		}
		child_needed += NumericCast<idx_t>(end - begin);
	}
	// Reserve + set the child size, then copy each row's child range into the
	// child vector at its *destination* offset (strings are added to the child
	// vector's own string heap; the per-row destination must be written
	// explicitly because CopyVarchar writes at index 0..length).
	ListVector::Reserve(target, child_needed);
	ListVector::SetListSize(target, child_needed);
#ifdef DUCKICE_DUCKDB_V2
	auto &child = ListVector::GetChildMutable(target);
#else
	auto &child = ListVector::GetEntry(target);
#endif
	auto child_out = WritableFlatData<string_t>(child);
	idx_t child_offset = 0;
	for (idx_t i = 0; i < count; i++) {
		idx_t row = start + i;
		uint64_t begin = view.offsets[row];
		uint64_t end = view.offsets[row + 1];
		idx_t length = NumericCast<idx_t>(end - begin);
		// Copy this row's child strings directly into the child vector at child_offset.
		const char *bytes = reinterpret_cast<const char *>(view.child->data);
		const uint64_t *offsets = view.child->offsets;
		for (idx_t k = 0; k < length; k++) {
			uint64_t s = offsets[begin + k];
			uint64_t e = offsets[begin + k + 1];
			if (e < s) {
				throw InternalException("DuckIce: malformed VARCHAR[] child offsets in batch");
			}
			child_out[child_offset + k] = StringVector::AddString(child, bytes + s, NumericCast<idx_t>(e - s));
			// Child validity: NULL child strings become NULL in the child vector.
			if (!view.child->IsValid(static_cast<uint64_t>(begin + k))) {
				FlatVector::SetNull(child, child_offset + k, true);
			}
		}
		out[i] = list_entry_t(child_offset, length);
		child_offset += length;
	}
	CopyValidity(view, target, start, count);
}

void ReferenceConstantValue(Vector &target, const Value &value, idx_t count) {
#ifdef DUCKICE_DUCKDB_V2
	target.Reference(value, count_t(count));
#else
	(void)count;
	target.Reference(value);
#endif
}

void CopyConstantColumn(const ColumnView &view, Vector &target, idx_t count) {
	if (!view.IsValid(0)) {
		ReferenceConstantValue(target, Value(target.GetType()), count);
		return;
	}
	switch (view.column->kind) {
	case DUCKICE_COLUMN_BIGINT:
		ReferenceConstantValue(target, Value::BIGINT(view.TypedData<int64_t>()[0]), count);
		break;
	case DUCKICE_COLUMN_TIMESTAMPTZ:
		ReferenceConstantValue(target, Value::TIMESTAMPTZ(timestamp_tz_t(view.TypedData<int64_t>()[0])), count);
		break;
	case DUCKICE_COLUMN_DOUBLE:
		ReferenceConstantValue(target, Value::DOUBLE(view.TypedData<double>()[0]), count);
		break;
	case DUCKICE_COLUMN_FLOAT:
		ReferenceConstantValue(target, Value::FLOAT(view.TypedData<float>()[0]), count);
		break;
	case DUCKICE_COLUMN_VARCHAR: {
		uint64_t begin = view.offsets[0];
		uint64_t end = view.offsets[1];
		if (end < begin) {
			throw InternalException("DuckIce: malformed constant VARCHAR offsets in batch");
		}
		std::string value;
		if (end > begin) {
			const char *bytes = reinterpret_cast<const char *>(view.data);
			value.assign(bytes + begin, NumericCast<size_t>(end - begin));
		}
		ReferenceConstantValue(target, Value(std::move(value)), count);
		break;
	}
	default:
		throw InternalException("DuckIce: unsupported constant column kind in batch");
	}
}

void CopyColumn(const ColumnView &view, Vector &target, idx_t start, idx_t count) {
	if (view.column->flags & DUCKICE_COLUMN_FLAG_CONSTANT) {
		CopyConstantColumn(view, target, count);
		return;
	}
	switch (view.column->kind) {
	case DUCKICE_COLUMN_BIGINT:
		CopyPrimitive<int64_t>(view, target, start, count);
		break;
	case DUCKICE_COLUMN_TIMESTAMPTZ:
		CopyPrimitive<timestamp_t>(view, target, start, count);
		break;
	case DUCKICE_COLUMN_DOUBLE:
		CopyPrimitive<double>(view, target, start, count);
		break;
	case DUCKICE_COLUMN_FLOAT:
		CopyPrimitive<float>(view, target, start, count);
		break;
	case DUCKICE_COLUMN_VARCHAR:
		CopyVarchar(view, target, start, count);
		break;
	case DUCKICE_COLUMN_VARCHAR_LIST:
		CopyVarcharList(view, target, start, count);
		break;
	default:
		throw InternalException("DuckIce: unsupported column kind in batch");
	}
}

} // namespace

void CopyBatchSegment(const DuckIceBatch &batch, DataChunk &output, idx_t start, idx_t count,
                      const std::string &statistic, const vector<column_t> *column_ids) {
	const auto total_cols = batch.column_count + (statistic.empty() ? 0 : 1);
	if (count == 0 || start + count > batch.rows) {
		throw InternalException("DuckIce: batch segment out of range");
	}
	if (column_ids && !column_ids->empty()) {
		if (column_ids->size() != output.ColumnCount()) {
			throw InternalException("DuckIce: projected column count mismatch");
		}
		SetOutputCardinality(output, count);
		for (idx_t out_idx = 0; out_idx < column_ids->size(); out_idx++) {
			const column_t col_id = (*column_ids)[out_idx];
			if (IsVirtualColumn(col_id)) {
				continue;
			}
			if (col_id == batch.column_count && !statistic.empty()) {
				ReferenceConstantValue(output.data[out_idx], Value(statistic), count);
				continue;
			}
			if (col_id >= batch.column_count) {
				throw InternalException("DuckIce: projected column index out of range");
			}
			vector<ColumnView> storage;
			MaterialiseViews(batch.columns[col_id], storage);
			CopyColumn(storage[0], output.data[out_idx], start, count);
		}
		output.Verify();
		return;
	}
	if (total_cols != output.ColumnCount()) {
		throw InternalException("DuckIce: batch segment out of range");
	}
	// Each column's views live in its own stable allocation for the copy.
	vector<unique_ptr<vector<ColumnView>>> views;
	views.reserve(batch.column_count);
	for (idx_t col = 0; col < batch.column_count; col++) {
		auto storage = make_uniq<vector<ColumnView>>();
		MaterialiseViews(batch.columns[col], *storage);
		views.push_back(std::move(storage));
	}
	SetOutputCardinality(output, count);
	for (idx_t col = 0; col < batch.column_count; col++) {
		CopyColumn((*views[col])[0], output.data[col], start, count);
	}
	// The reader validated the selector before emitting this batch. Its label
	// is constant across all rows, so it never needs a Rust batch buffer.
	if (!statistic.empty()) {
		auto &column = output.data[batch.column_count];
		ReferenceConstantValue(column, Value(statistic), count);
	}
	output.Verify();
}

//===----------------------------------------------------------------------===//
// Table function plumbing
//===----------------------------------------------------------------------===//

unique_ptr<GlobalTableFunctionState> ScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<ScanBindData>();
	return make_uniq<ScanGlobalState>(context, bind, input.column_ids);
}

unique_ptr<LocalTableFunctionState> ScanInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                  GlobalTableFunctionState *global_state) {
	// init_local must never re-open a session; it only marks the local state.
	return make_uniq<ScanLocalState>();
}

void ScanFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<ScanGlobalState>();
	if (state.finished) {
		SetOutputCardinality(output, 0);
		return;
	}
	for (;;) {
		if (IsInterrupted(context)) {
			// The host interrupt path: cancel, release, and let DuckDB surface
			// its own InterruptException on the next pipeline check.
			AbiCancel(state.scan);
			state.ReleaseBatch();
			state.finished = true;
			SetOutputCardinality(output, 0);
			return;
		}
		if (state.batch) {
			const auto rows = NumericCast<idx_t>(state.batch->rows);
			const auto count = MinValue<idx_t>(rows - state.cursor, STANDARD_VECTOR_SIZE);
			if (count != 0) {
				const auto &bind = input.bind_data->Cast<ScanBindData>();
				const vector<column_t> *proj =
				    state.projected_column_ids.empty() ? nullptr : &state.projected_column_ids;
				CopyBatchSegment(*state.batch, output, state.cursor, count, bind.request->statistic, proj);
				state.cursor += count;
			}
			if (state.cursor == rows) {
				state.ReleaseBatch();
				state.cursor = 0;
			}
			if (count != 0) {
				return;
			}
		}
		const DuckIceBatch *batch = nullptr;
		DuckIceError *error = nullptr;
		uint32_t status = AbiNext(state.scan, WAIT_SLICE_MS, &batch, &error);
		switch (status) {
		case DUCKICE_STATUS_PENDING:
			// Waiting on network/decode: loop so IsInterrupted is polled again.
			continue;
		case DUCKICE_STATUS_BATCH:
			state.batch = batch;
			continue;
		case DUCKICE_STATUS_END:
			state.ReleaseBatch();
			state.finished = true;
			SetOutputCardinality(output, 0);
			return;
		case DUCKICE_STATUS_ERROR:
		default:
			state.Fail(status, error);
			return;
		}
	}
}

TableFunction MakeScanFunction(const char *name, const vector<LogicalType> &arguments,
                              table_function_bind_t bind, bool projection_pushdown) {
	TableFunction function(name, arguments, ScanFunction, bind, ScanInitGlobal, ScanInitLocal);
	// The bind callback declares the named parameters it accepts; the scan is a
	// single producer per execution (GlobalTableFunctionState::MaxThreads == 1).
	function.projection_pushdown = projection_pushdown;
	function.filter_pushdown = false;
	return function;
}

} // namespace duckice
