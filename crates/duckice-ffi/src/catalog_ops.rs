//! STAC discovery operations (T042/T043): `icechunk_catalog` and
//! `icechunk_variables`, plus collection-id resolution for the read functions.

use std::sync::Arc;

use duckice_core::catalog::{Catalog, CatalogEntry, CatalogError, VariableHint};
use duckice_core::runtime::RuntimeError;

use crate::abi::{
    Batch, Column, CopiedRequest, COLUMN_VARCHAR, COLUMN_VARCHAR_LIST, ERROR_CATALOG, ERROR_SOURCE,
    OP_CATALOG, OP_VARIABLES,
};
use crate::execution::{start_with_producer, BatchInput, ScanError, ScanInner};

/// Column-oriented storage for one output batch.
// Every field owns buffers the Column records point into.
#[allow(dead_code)]
struct Store {
    columns: Vec<Column>,
    varchar: Vec<(Vec<u8>, Vec<u64>)>,
    list_child: (Vec<u8>, Vec<u64>),
    list_offsets: Vec<u64>,
}

// SAFETY: every pointer in `columns` targets a buffer owned by this Store.
unsafe impl Send for Store {}

pub(crate) fn encode_varchar_column(values: &[Option<&str>]) -> (Vec<u8>, Vec<u64>) {
    let mut data = Vec::new();
    let mut offsets = vec![0u64];
    for value in values {
        if let Some(text) = value {
            data.extend_from_slice(text.as_bytes());
        }
        offsets.push(data.len() as u64);
    }
    (data, offsets)
}

/// Resolve a unique collection entry from discovered catalog entries.
///
/// Returns a `catalog` error if the collection is missing (distinguishing an
/// incomplete catalog where sibling child links failed) or declared by more
/// than one document.
pub(crate) fn resolve_unique_collection<'a>(
    collection_id: &str,
    entries: &'a [CatalogEntry],
) -> Result<&'a CatalogEntry, ScanError> {
    let matching: Vec<&CatalogEntry> = entries
        .iter()
        .filter(|entry| entry.collection_id.as_deref() == Some(collection_id))
        .collect();
    if matching.is_empty() {
        let incomplete = entries.iter().any(|entry| entry.collection_id.is_none());
        return Err(ScanError::new(
            ERROR_CATALOG,
            if incomplete {
                "catalog is incomplete: some child links failed and the collection was not found"
                    .to_owned()
            } else {
                format!("catalog error: collection {collection_id:?} not found in catalog")
            },
        ));
    }
    if matching.len() > 1 {
        return Err(ScanError::new(
            ERROR_CATALOG,
            format!(
                "catalog error: collection {collection_id:?} is ambiguous: {} documents declare it",
                matching.len()
            ),
        ));
    }
    Ok(matching[0])
}

fn validity(values: &[bool]) -> Vec<u8> {
    let mut bytes = vec![0u8; values.len().div_ceil(8)];
    for (index, valid) in values.iter().enumerate() {
        if *valid {
            bytes[index / 8] |= 1 << (index % 8);
        }
    }
    bytes
}

/// A batch with a `StoreWithChild` whose list column points at the boxed child.
struct StoreWithChild {
    inner: Store,
    child: Box<crate::abi::Column>,
}

// SAFETY: every pointer targets a buffer owned by this struct.
unsafe impl Send for StoreWithChild {}

fn finish_batch(
    n: u64,
    columns: Vec<Column>,
    varchar: Vec<(Vec<u8>, Vec<u64>)>,
    validities: Vec<Vec<u8>>,
    list_child: (Vec<u8>, Vec<u64>),
    list_offsets: Vec<u64>,
    list_index: usize,
    child: Box<Column>,
) -> BatchInput {
    let count = columns.len() as u64;
    let store = Box::new(StoreWithChild {
        inner: Store {
            columns,
            varchar: varchar
                .into_iter()
                .chain(validities.into_iter().map(|v| (v, Vec::new())))
                .collect(),
            list_child,
            list_offsets,
        },
        child,
    });
    let store = Box::leak(store);
    store.inner.columns[list_index].child = &*store.child;
    let batch = Box::new(Batch {
        rows: n,
        column_count: count,
        columns: store.inner.columns.as_ptr(),
    });
    let store_box: Box<StoreWithChild> = unsafe { Box::from_raw(store) };
    // SAFETY: all pointers target buffers owned by the store.
    unsafe { BatchInput::new(batch, store_box) }
}

fn push_varchar(
    columns: &mut Vec<Column>,
    varchar: &mut Vec<(Vec<u8>, Vec<u64>)>,
    validities: &mut Vec<Vec<u8>>,
    n: u64,
    values: &[Option<&str>],
) {
    let (data, offsets) = encode_varchar_column(values);
    let valid: Vec<bool> = values.iter().map(|value| value.is_some()).collect();
    let all_valid = valid.iter().all(|v| *v);
    let validity = validity(&valid);
    columns.push(Column {
        kind: COLUMN_VARCHAR,
        reserved: 0,
        count: n,
        validity: if all_valid {
            std::ptr::null()
        } else {
            validity.as_ptr()
        },
        data: data.as_ptr(),
        data_bytes: data.len() as u64,
        offsets: offsets.as_ptr(),
        child: std::ptr::null(),
    });
    varchar.push((data, offsets));
    validities.push(validity);
}

fn push_varchar_list(
    columns: &mut Vec<Column>,
    list_child: &mut (Vec<u8>, Vec<u64>),
    list_offsets: &mut Vec<u64>,
    n: u64,
    lists: &[&[String]],
) -> Box<Column> {
    let mut child_data = Vec::new();
    let mut child_offsets = vec![0u64];
    let mut offsets = vec![0u64];
    for list in lists {
        for item in *list {
            child_data.extend_from_slice(item.as_bytes());
            child_offsets.push(child_data.len() as u64);
        }
        offsets.push(offsets.last().copied().unwrap_or(0) + list.len() as u64);
    }
    let child = Box::new(Column {
        kind: COLUMN_VARCHAR,
        reserved: 0,
        count: (child_offsets.len() - 1) as u64,
        validity: std::ptr::null(),
        data: child_data.as_ptr(),
        data_bytes: child_data.len() as u64,
        offsets: child_offsets.as_ptr(),
        child: std::ptr::null(),
    });
    columns.push(Column {
        kind: COLUMN_VARCHAR_LIST,
        reserved: 0,
        count: n,
        validity: std::ptr::null(),
        data: std::ptr::null(),
        data_bytes: 0,
        offsets: offsets.as_ptr(),
        child: &*child,
    });
    *list_child = (child_data, child_offsets);
    *list_offsets = offsets;
    child
}

/// Catalog batch: catalog_url, collection_id, version, title, repo_uri, license,
/// grid_hint, time_axes[], status, reason.
fn catalog_batch(entries: &[CatalogEntry]) -> BatchInput {
    let n = entries.len() as u64;
    let mut columns = Vec::with_capacity(10);
    let mut varchar = Vec::new();
    let mut validities = Vec::new();
    let mut list_child = (Vec::new(), Vec::new());
    let mut list_offsets = Vec::new();

    let catalog_urls: Vec<Option<&str>> = entries
        .iter()
        .map(|entry| Some(entry.catalog_url.as_str()))
        .collect();
    let collection_ids: Vec<Option<&str>> = entries
        .iter()
        .map(|entry| entry.collection_id.as_deref())
        .collect();
    let versions: Vec<Option<&str>> = entries
        .iter()
        .map(|entry| entry.version.as_deref())
        .collect();
    let titles: Vec<Option<&str>> = entries.iter().map(|entry| entry.title.as_deref()).collect();
    let repo_uris: Vec<Option<&str>> = entries
        .iter()
        .map(|entry| entry.repo_uri.as_deref())
        .collect();
    let licenses: Vec<Option<&str>> = entries
        .iter()
        .map(|entry| entry.license.as_deref())
        .collect();
    let grid_hints: Vec<Option<&str>> = entries
        .iter()
        .map(|entry| entry.grid_hint.as_deref())
        .collect();
    for values in [
        &catalog_urls,
        &collection_ids,
        &versions,
        &titles,
        &repo_uris,
        &licenses,
        &grid_hints,
    ] {
        push_varchar(&mut columns, &mut varchar, &mut validities, n, values);
    }

    let time_axes: Vec<&[String]> = entries
        .iter()
        .map(|entry| entry.time_axes.as_slice())
        .collect();
    let child = push_varchar_list(
        &mut columns,
        &mut list_child,
        &mut list_offsets,
        n,
        &time_axes,
    );
    // `time_axes` is a descriptive hint: an undeclared axis list is SQL NULL.
    let axes_valid: Vec<bool> = time_axes.iter().map(|axes| !axes.is_empty()).collect();
    if axes_valid.iter().any(|valid| !*valid) {
        let axes_validity = validity(&axes_valid);
        let list_column = columns.last_mut().expect("time_axes column");
        list_column.validity = axes_validity.as_ptr();
        validities.push(axes_validity);
    }

    let statuses: Vec<Option<&str>> = entries
        .iter()
        .map(|entry| Some(entry.status.as_str()))
        .collect();
    let reasons: Vec<Option<&str>> = entries
        .iter()
        .map(|entry| entry.reason.as_deref())
        .collect();
    for values in [&statuses, &reasons] {
        push_varchar(&mut columns, &mut varchar, &mut validities, n, values);
    }

    finish_batch(
        n,
        columns,
        varchar,
        validities,
        list_child,
        list_offsets,
        7,
        child,
    )
}

/// Variables batch: variable, dimensions[], units, status, reason.
fn variables_batch(hints: &[VariableHint]) -> BatchInput {
    let n = hints.len() as u64;
    let mut columns = Vec::with_capacity(5);
    let mut varchar = Vec::new();
    let mut validities = Vec::new();
    let mut list_child = (Vec::new(), Vec::new());
    let mut list_offsets = Vec::new();

    let variable: Vec<Option<&str>> = hints.iter().map(|hint| hint.variable.as_deref()).collect();
    push_varchar(&mut columns, &mut varchar, &mut validities, n, &variable);

    let lists: Vec<&[String]> = hints
        .iter()
        .map(|hint| hint.dimensions.as_slice())
        .collect();
    let child = push_varchar_list(&mut columns, &mut list_child, &mut list_offsets, n, &lists);

    let units: Vec<Option<&str>> = hints.iter().map(|hint| hint.units.as_deref()).collect();
    let statuses: Vec<Option<&str>> = hints
        .iter()
        .map(|hint| Some(hint.status.as_str()))
        .collect();
    let reasons: Vec<Option<&str>> = hints.iter().map(|hint| hint.reason.as_deref()).collect();
    for values in [&units, &statuses, &reasons] {
        push_varchar(&mut columns, &mut varchar, &mut validities, n, values);
    }

    finish_batch(
        n,
        columns,
        varchar,
        validities,
        list_child,
        list_offsets,
        1,
        child,
    )
}

/// Dispatch a catalog op. Returns `None` when `op` is not a catalog op.
pub(crate) fn start_catalog(
    request: &CopiedRequest,
    scan: &Arc<ScanInner>,
) -> Option<Result<(), RuntimeError>> {
    if !matches!(request.op, OP_CATALOG | OP_VARIABLES) {
        return None;
    }
    let op = request.op;
    let text = |bytes: &[u8], name: &str| -> Result<String, ScanError> {
        String::from_utf8(bytes.to_vec())
            .map_err(|_| ScanError::new(ERROR_SOURCE, format!("{name} is not UTF-8")))
    };
    let payload = match op {
        OP_CATALOG => match text(&request.catalog_url, "catalog_url") {
            Ok(url) => Ok((url, String::new())),
            Err(error) => Err(error),
        },
        OP_VARIABLES => {
            match (
                text(&request.source, "collection_id"),
                text(&request.catalog_url, "catalog_url"),
            ) {
                (Ok(id), Ok(url)) if !id.is_empty() && !url.is_empty() => Ok((url, id)),
                (Ok(_), Ok(_)) => Err(ScanError::new(
                    ERROR_SOURCE,
                    "icechunk_variables requires collection_id and catalog_url",
                )),
                (Err(error), _) | (_, Err(error)) => Err(error),
            }
        }
        _ => unreachable!("checked above"),
    };
    let (catalog_url, collection_id) = match payload {
        Ok(parts) => parts,
        Err(error) => {
            return Some(start_with_producer(
                scan,
                move |_| async move { Err(error) },
            ))
        }
    };
    Some(start_with_producer(scan, move |producer| async move {
        let execution = producer.start_transport()?;
        let entries =
            Catalog::discover(&catalog_url, &execution)
                .await
                .map_err(|error: CatalogError| {
                    let text = error.to_string();
                    // Name the category in the message: the SQL contract allows
                    // "transport or catalog" for root failures.
                    let category = match &error {
                        CatalogError::Transport(_) => "catalog transport failure",
                        CatalogError::Catalog(_) => "catalog error",
                        CatalogError::Access(_) => "catalog access denied",
                    };
                    ScanError::new(error.code(), format!("{category}: {text}"))
                })?;
        if op == OP_CATALOG {
            if !entries.is_empty() {
                let batch = catalog_batch(&entries);
                producer.submit_batch(batch).await?;
            }
            producer.finish();
            return Ok(());
        }
        let _ = resolve_unique_collection(&collection_id, &entries)?;
        let hints = duckice_core::catalog::variables(&collection_id, &entries);
        if !hints.is_empty() {
            let batch = variables_batch(&hints);
            producer.submit_batch(batch).await?;
        }
        producer.finish();
        Ok(())
    }))
}
