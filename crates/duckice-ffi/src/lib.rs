//! DuckIce internal C ABI v1 (`extern "C"`, `duckice_`-prefixed symbols),
//! consumed by the C++ DuckDB table-function layer.
//!
//! The ABI record layouts, ownership rules and error codes are specified in
//! `specs/001-read-icechunk/contracts/ffi-interface.md`; the mirrored C
//! declarations live in `src/include/duckice_ffi.h`. This crate is built as a
//! `staticlib` so the extension links it directly.
//!
//! * `abi` — record layouts, validation and the status/op/column constants.
//! * `execution` — runtime/scan handles, request copying, the bounded batch
//!   queue, cancellation and panic isolation (T011).

use duckice_core as _;

mod abi;
mod catalog_ops;
mod execution;
#[cfg(feature = "test-probes")]
mod probes;
mod read_ops;

/// ABI version recorded in `ffi-interface.md` (`abi=1`).
pub const ABI_VERSION: u32 = 1;

/// Offline URL/source validation shared by the DuckDB bind callbacks.
/// A null catalog pointer represents an omitted catalog URL.
///
/// # Safety
/// Non-null byte ranges must remain readable for the duration of the call.
#[no_mangle]
pub(crate) unsafe extern "C" fn duckice_validate_source(
    source: abi::Bytes,
    catalog: abi::Bytes,
) -> u32 {
    unsafe fn text(bytes: &abi::Bytes) -> Option<&str> {
        let len = usize::try_from(bytes.len).ok()?;
        if len == 0 {
            return Some("");
        }
        if bytes.ptr.is_null() || len > isize::MAX as usize {
            return None;
        }
        // The caller holds the buffers through the enclosing FFI call.
        std::str::from_utf8(unsafe { std::slice::from_raw_parts(bytes.ptr, len) }).ok()
    }
    std::panic::catch_unwind(|| {
        let Some(source) = (unsafe { text(&source) }) else {
            return abi::ERROR_SOURCE;
        };
        let catalog_url = if catalog.ptr.is_null() && catalog.len == 0 {
            None
        } else if let Some(url) = unsafe { text(&catalog) } {
            Some(url)
        } else {
            return abi::ERROR_SOURCE;
        };
        match duckice_core::request::Source::from_sql_inputs(source, catalog_url) {
            Ok(_) => 0,
            Err(error) => error.ffi_code(),
        }
    })
    .unwrap_or(abi::ERROR_INTERNAL)
}
