//! Explicit STAC Catalog discovery for Icechunk repositories.
//!
//! Catalog documents are fetched through the instrumented HTTPS transport;
//! only direct child links and direct Collection assets are considered.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
};

use async_trait::async_trait;
use serde_json::{Map, Value};
use tokio::{sync::Semaphore, task::JoinSet};
use url::Url;

use crate::transport::{self, ExecutionContext, TransportError};

const MAX_CONCURRENT_CHILD_REQUESTS: usize = 4;
const ICECHUNK_MEDIA_TYPE: &str = "application/x-icechunk";

/// Status hint shown by catalog and variable discovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogStatus {
    Candidate,
    Unsupported,
    Unknown,
}

impl CatalogStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Candidate => "candidate",
            Self::Unsupported => "unsupported",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for CatalogStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// One directly linked STAC Collection and its Icechunk asset hint.
#[derive(Clone, PartialEq, Eq)]
pub struct CatalogEntry {
    pub catalog_url: String,
    pub collection_id: Option<String>,
    pub version: Option<String>,
    pub title: Option<String>,
    pub repo_uri: Option<String>,
    pub license: Option<String>,
    pub grid_hint: Option<String>,
    pub time_axes: Vec<String>,
    pub status: CatalogStatus,
    pub reason: Option<String>,
    collection_document_url: Option<String>,
    cube_variables: Option<Map<String, Value>>,
}

impl fmt::Debug for CatalogEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("CatalogEntry");
        debug
            .field("catalog_url", &redact_url(&self.catalog_url))
            .field("collection_id", &self.collection_id)
            .field("version", &self.version)
            .field("title", &self.title)
            .field("repo_uri", &self.repo_uri.as_deref().map(redact_url))
            .field("license", &self.license)
            .field("grid_hint", &self.grid_hint)
            .field("time_axes", &self.time_axes)
            .field("status", &self.status)
            .field("reason", &self.reason)
            .field(
                "collection_document_url",
                &self.collection_document_url.as_deref().map(redact_url),
            )
            .field(
                "cube_variable_count",
                &self.cube_variables.as_ref().map(Map::len),
            );
        debug.finish()
    }
}

/// One variable declaration and the Collection's discovery status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariableHint {
    pub variable: Option<String>,
    pub dimensions: Vec<String>,
    pub units: Option<String>,
    pub status: CatalogStatus,
    pub reason: Option<String>,
}

/// Failure categories used by the SQL and FFI contracts: catalog 2, access 3,
/// and transport 4.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    Catalog(String),
    Access(String),
    Transport(String),
}

impl CatalogError {
    pub const fn code(&self) -> u32 {
        match self {
            Self::Catalog(_) => 2,
            Self::Access(_) => 3,
            Self::Transport(_) => 4,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Catalog(message) | Self::Access(message) | Self::Transport(message) => message,
        }
    }

    fn is_access(&self) -> bool {
        matches!(self, Self::Access(_))
    }

    fn child_failure_kind(&self) -> &'static str {
        match self {
            Self::Catalog(_) => "invalid STAC document",
            Self::Access(_) => "catalog access was cancelled or denied",
            Self::Transport(_) => "catalog transport failed",
        }
    }
}

impl fmt::Display for CatalogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} (code {})", self.message(), self.code())
    }
}

impl std::error::Error for CatalogError {}

/// Fetch and parse one anonymous HTTPS STAC JSON document.
pub async fn fetch_json(url: &str, execution: &ExecutionContext) -> Result<Value, CatalogError> {
    let url = parse_https_url(url)?;
    fetch_json_at(&url, execution).await
}

/// Discover direct child Collections in a STAC Catalog.
pub struct Catalog;

impl Catalog {
    pub async fn discover(
        catalog_url: &str,
        execution: &ExecutionContext,
    ) -> Result<Vec<CatalogEntry>, CatalogError> {
        let root_url = parse_https_url(catalog_url)?;
        discover_with_fetcher(
            catalog_url.to_owned(),
            root_url,
            execution,
            Arc::new(HttpFetcher),
        )
        .await
    }
}

/// Return variable hints for all entries matching `collection_id`.
pub fn variables(collection_id: &str, entries: &[CatalogEntry]) -> Vec<VariableHint> {
    let mut hints = Vec::new();
    for entry in entries
        .iter()
        .filter(|entry| entry.collection_id.as_deref() == Some(collection_id))
    {
        let Some(variables) = entry
            .cube_variables
            .as_ref()
            .filter(|value| !value.is_empty())
        else {
            let reason = match &entry.reason {
                Some(parent_reason) => {
                    format!("{parent_reason}; collection does not declare cube:variables")
                }
                None => "collection does not declare cube:variables".to_owned(),
            };
            hints.push(VariableHint {
                variable: None,
                dimensions: Vec::new(),
                units: None,
                status: CatalogStatus::Unknown,
                reason: Some(reason),
            });
            continue;
        };

        for (name, metadata) in variables {
            let dimensions = metadata
                .get("dimensions")
                .and_then(Value::as_array)
                .map(|dimensions| {
                    dimensions
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            hints.push(VariableHint {
                variable: Some(name.clone()),
                dimensions,
                units: metadata
                    .get("unit")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                status: entry.status,
                reason: entry.reason.clone(),
            });
        }
    }
    hints
}

#[async_trait]
trait Fetcher: Send + Sync {
    async fn fetch(&self, url: &Url, execution: &ExecutionContext) -> Result<Value, CatalogError>;
}

struct HttpFetcher;

#[async_trait]
impl Fetcher for HttpFetcher {
    async fn fetch(&self, url: &Url, execution: &ExecutionContext) -> Result<Value, CatalogError> {
        fetch_json_at(url, execution).await
    }
}

async fn discover_with_fetcher(
    catalog_url: String,
    root_url: Url,
    execution: &ExecutionContext,
    fetcher: Arc<dyn Fetcher>,
) -> Result<Vec<CatalogEntry>, CatalogError> {
    let root = fetch_document(fetcher.as_ref(), &root_url, execution).await?;
    let root_object = root.as_object().ok_or_else(|| {
        CatalogError::Catalog(format!(
            "STAC root at {} must be an object",
            redacted_origin(&root_url)
        ))
    })?;
    if root_object.get("type").and_then(Value::as_str) != Some("Catalog") {
        return Err(CatalogError::Catalog(format!(
            "STAC root at {} is not a Catalog",
            redacted_origin(&root_url)
        )));
    }
    let links = root_object
        .get("links")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            CatalogError::Catalog(format!(
                "STAC root at {} has no links array",
                redacted_origin(&root_url)
            ))
        })?;

    let mut entries: Vec<Option<CatalogEntry>> = Vec::new();
    let mut jobs = Vec::new();
    let mut seen_child_urls = HashSet::new();

    for link in links {
        let Some(link) = link.as_object() else {
            continue;
        };
        if link.get("rel").and_then(Value::as_str) != Some("child") {
            continue;
        }
        let Some(href) = link.get("href").and_then(Value::as_str) else {
            entries.push(Some(unknown_link_entry(
                &catalog_url,
                redacted_origin(&root_url),
                "child link has no string href",
            )));
            continue;
        };
        let child_url = match root_url.join(href) {
            Ok(url) => url,
            Err(_) => {
                entries.push(Some(unknown_link_entry(
                    &catalog_url,
                    redacted_link_origin(&root_url, href),
                    "child link could not be resolved",
                )));
                continue;
            }
        };
        if !seen_child_urls.insert(child_url.as_str().to_owned()) {
            continue;
        }

        let row_index = entries.len();
        entries.push(Some(unknown_child_entry(
            &catalog_url,
            &child_url,
            "child document could not be read",
        )));
        jobs.push((row_index, child_url));
    }

    let child_concurrency = execution
        .max_in_flight_requests()
        .min(MAX_CONCURRENT_CHILD_REQUESTS);
    let semaphore = Arc::new(Semaphore::new(child_concurrency));
    let mut tasks = JoinSet::new();
    for (row_index, child_url) in jobs {
        let fetcher = Arc::clone(&fetcher);
        let semaphore = Arc::clone(&semaphore);
        let execution = execution.clone();
        tasks.spawn(async move {
            let permit = semaphore
                .acquire_owned()
                .await
                .map_err(|_| CatalogError::Access("catalog request cancelled".to_owned()))?;
            if execution.is_cancelled() {
                return Err(CatalogError::Access("catalog request cancelled".to_owned()));
            }
            let result = fetch_document(fetcher.as_ref(), &child_url, &execution).await;
            drop(permit);
            Ok((row_index, child_url, result))
        });
    }

    while let Some(joined) = tasks.join_next().await {
        let (row_index, child_url, result) = match joined {
            Ok(Ok(value)) => value,
            Ok(Err(error)) if error.is_access() => {
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                return Err(error);
            }
            Ok(Err(_)) | Err(_) => continue,
        };

        match result {
            Ok(document) => match collection_entry(&catalog_url, &child_url, document) {
                Ok(Some(entry)) => entries[row_index] = Some(entry),
                Ok(None) => entries[row_index] = None,
                Err(reason) => {
                    entries[row_index] =
                        Some(unknown_child_entry(&catalog_url, &child_url, reason));
                }
            },
            Err(error) if error.is_access() => {
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                return Err(error);
            }
            Err(error) => {
                entries[row_index] = Some(unknown_child_entry(
                    &catalog_url,
                    &child_url,
                    error.child_failure_kind(),
                ));
            }
        }
    }

    let mut entries: Vec<CatalogEntry> = entries.into_iter().flatten().collect();
    mark_duplicate_collection_ids(&mut entries);
    Ok(entries)
}

async fn fetch_document(
    fetcher: &dyn Fetcher,
    url: &Url,
    execution: &ExecutionContext,
) -> Result<Value, CatalogError> {
    fetcher.fetch(url, execution).await
}

async fn fetch_json_at(url: &Url, execution: &ExecutionContext) -> Result<Value, CatalogError> {
    let bytes = transport::https_get(url.as_str(), execution)
        .await
        .map_err(|error| map_transport_error(url, error))?;
    serde_json::from_slice(&bytes).map_err(|_| {
        CatalogError::Catalog(format!(
            "STAC response from {} is not valid JSON",
            redacted_origin(url)
        ))
    })
}

fn map_transport_error(url: &Url, error: TransportError) -> CatalogError {
    let origin = redacted_origin(url);
    match error {
        TransportError::Cancelled => {
            CatalogError::Access(format!("STAC request to {origin} was cancelled"))
        }
        TransportError::HttpStatus(status) if (300..400).contains(&status) => {
            CatalogError::Transport(format!(
                "STAC redirect response from {origin} was not followed"
            ))
        }
        TransportError::HttpStatus(status) => CatalogError::Transport(format!(
            "STAC request to {origin} returned HTTP status {status}"
        )),
        TransportError::RequestTimedOut => {
            CatalogError::Transport(format!("STAC request to {origin} timed out"))
        }
        TransportError::InvalidUrl | TransportError::HttpsRequired => {
            CatalogError::Transport(format!("STAC URL at {origin} must be anonymous HTTPS"))
        }
        _ => CatalogError::Transport(format!("unable to fetch STAC document from {origin}")),
    }
}

fn parse_https_url(raw: &str) -> Result<Url, CatalogError> {
    let url = Url::parse(raw)
        .map_err(|_| CatalogError::Transport("invalid STAC document URL".to_owned()))?;
    if !is_anonymous_https(&url) {
        return Err(CatalogError::Transport(format!(
            "STAC URL at {} must be anonymous HTTPS",
            redacted_origin(&url)
        )));
    }
    Ok(url)
}

fn is_anonymous_https(url: &Url) -> bool {
    if url.scheme() != "https" || url.host_str().is_none() || url.fragment().is_some() {
        return false;
    }
    let authority = url
        .as_str()
        .split_once("://")
        .map(|(_, rest)| rest.split(['/', '?', '#']).next().unwrap_or_default());
    url.username().is_empty()
        && url.password().is_none()
        && !authority.is_some_and(|authority| authority.contains('@'))
}

fn redacted_origin(url: &Url) -> String {
    url.origin().ascii_serialization()
}

fn redact_url(raw: &str) -> String {
    Url::parse(raw)
        .map(|url| redacted_origin(&url))
        .unwrap_or_else(|_| "<invalid-url>".to_owned())
}

fn redacted_link_origin(root_url: &Url, href: &str) -> String {
    root_url
        .join(href)
        .map(|url| redacted_origin(&url))
        .unwrap_or_else(|_| redacted_origin(root_url))
}

fn unknown_link_entry(catalog_url: &str, origin: String, reason: &str) -> CatalogEntry {
    CatalogEntry {
        catalog_url: catalog_url.to_owned(),
        collection_id: None,
        version: None,
        title: None,
        repo_uri: None,
        license: None,
        grid_hint: None,
        time_axes: Vec::new(),
        status: CatalogStatus::Unknown,
        reason: Some(format!("child link at {origin}: {reason}")),
        collection_document_url: None,
        cube_variables: None,
    }
}

fn unknown_child_entry(catalog_url: &str, child_url: &Url, reason: &str) -> CatalogEntry {
    CatalogEntry {
        catalog_url: catalog_url.to_owned(),
        collection_id: None,
        version: None,
        title: None,
        repo_uri: None,
        license: None,
        grid_hint: None,
        time_axes: Vec::new(),
        status: CatalogStatus::Unknown,
        reason: Some(format!(
            "child document at {}: {reason}",
            redacted_origin(child_url)
        )),
        collection_document_url: Some(child_url.as_str().to_owned()),
        cube_variables: None,
    }
}

fn collection_entry(
    catalog_url: &str,
    document_url: &Url,
    document: Value,
) -> Result<Option<CatalogEntry>, &'static str> {
    if document.get("type").and_then(Value::as_str) == Some("Catalog") {
        return Ok(None);
    }
    if document.get("type").and_then(Value::as_str) != Some("Collection") {
        return Err("child document is not a STAC Collection");
    }
    let collection_id = document
        .get("id")
        .and_then(Value::as_str)
        .ok_or("Collection has no string id")?;

    let mut candidates = HashSet::new();
    if let Some(assets) = document.get("assets").and_then(Value::as_object) {
        for asset in assets.values() {
            if asset.get("type").and_then(Value::as_str) != Some(ICECHUNK_MEDIA_TYPE) {
                continue;
            }
            let Some(href) = asset.get("href").and_then(Value::as_str) else {
                continue;
            };
            let Ok(asset_url) = document_url.join(href) else {
                continue;
            };
            if is_anonymous_https(&asset_url) {
                candidates.insert(asset_url.as_str().to_owned());
            }
        }
    }

    // Dynamical publishes both forms of the same WN3 repository. Preserve a
    // lone URL verbatim and treat all other distinct URLs as ambiguous.
    if candidates.len() == 2 {
        let alias = candidates
            .iter()
            .find(|url| {
                url.strip_suffix('/').is_some_and(|base| {
                    crate::session::is_wn3_repository(base) && candidates.contains(base)
                })
            })
            .cloned();
        if let Some(alias) = alias {
            candidates.remove(&alias);
        }
    }

    let (repo_uri, status, reason) = match candidates.len() {
        0 => (
            None,
            CatalogStatus::Unsupported,
            Some("Collection has no HTTPS application/x-icechunk asset".to_owned()),
        ),
        1 => (
            candidates.into_iter().next(),
            CatalogStatus::Candidate,
            None,
        ),
        _ => (
            None,
            CatalogStatus::Unknown,
            Some("Collection has multiple distinct Icechunk asset URLs".to_owned()),
        ),
    };

    // A collection with a unique repository but without `cube:variables` is
    // still a candidate for reading (the snapshot validates the layout); the
    // missing description is reported as a hint, per the failure matrix.
    let (status, reason) = match status {
        CatalogStatus::Candidate
            if !document
                .get("cube:variables")
                .and_then(Value::as_object)
                .is_some_and(|variables| !variables.is_empty()) =>
        {
            (
                CatalogStatus::Candidate,
                Some("collection does not declare cube:variables".to_owned()),
            )
        }
        other => (other, reason),
    };

    Ok(Some(CatalogEntry {
        catalog_url: catalog_url.to_owned(),
        collection_id: Some(collection_id.to_owned()),
        version: document
            .get("version")
            .and_then(Value::as_str)
            .map(str::to_owned),
        title: document
            .get("title")
            .and_then(Value::as_str)
            .map(str::to_owned),
        repo_uri,
        license: document
            .get("license")
            .and_then(Value::as_str)
            .map(str::to_owned),
        grid_hint: document
            .get("grid_hint")
            .and_then(Value::as_str)
            .map(str::to_owned),
        time_axes: document
            .get("time_axes")
            .and_then(Value::as_array)
            .map(|axes| {
                axes.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default(),
        status,
        reason,
        collection_document_url: Some(document_url.as_str().to_owned()),
        cube_variables: document
            .get("cube:variables")
            .and_then(Value::as_object)
            .cloned(),
    }))
}

fn mark_duplicate_collection_ids(entries: &mut [CatalogEntry]) {
    let mut documents_by_id: HashMap<String, HashSet<String>> = HashMap::new();
    for entry in entries.iter() {
        let (Some(collection_id), Some(document_url)) = (
            entry.collection_id.as_deref(),
            entry.collection_document_url.as_deref(),
        ) else {
            continue;
        };
        documents_by_id
            .entry(collection_id.to_owned())
            .or_default()
            .insert(document_url.to_owned());
    }

    let duplicate_ids: HashSet<String> = documents_by_id
        .into_iter()
        .filter_map(|(collection_id, documents)| (documents.len() > 1).then_some(collection_id))
        .collect();
    for entry in entries {
        if entry
            .collection_id
            .as_deref()
            .is_some_and(|collection_id| duplicate_ids.contains(collection_id))
        {
            entry.repo_uri = None;
            entry.status = CatalogStatus::Unknown;
            entry.reason = Some("different Collection documents declare the same id".to_owned());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::{TransportConfig, TransportRuntime};
    use serde_json::json;
    use std::sync::Mutex;

    struct FakeFetcher {
        documents: Mutex<HashMap<String, Result<Value, CatalogError>>>,
        requests: Mutex<Vec<String>>,
    }

    impl FakeFetcher {
        fn new(documents: impl IntoIterator<Item = (String, Result<Value, CatalogError>)>) -> Self {
            Self {
                documents: Mutex::new(documents.into_iter().collect()),
                requests: Mutex::new(Vec::new()),
            }
        }

        fn requests(&self) -> Vec<String> {
            self.requests.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Fetcher for FakeFetcher {
        async fn fetch(
            &self,
            url: &Url,
            _execution: &ExecutionContext,
        ) -> Result<Value, CatalogError> {
            self.requests.lock().unwrap().push(url.as_str().to_owned());
            self.documents
                .lock()
                .unwrap()
                .get(url.as_str())
                .cloned()
                .unwrap_or_else(|| {
                    Err(CatalogError::Transport(
                        "mock document was not registered".to_owned(),
                    ))
                })
        }
    }

    fn execution() -> ExecutionContext {
        TransportRuntime::new(TransportConfig {
            test_mode: true,
            ..TransportConfig::default()
        })
        .unwrap()
        .start_execution()
        .unwrap()
    }

    fn root(links: Value) -> Value {
        json!({"type": "Catalog", "links": links})
    }

    fn collection(id: &str, assets: Value) -> Value {
        json!({
            "type": "Collection",
            "id": id,
            "assets": assets,
        })
    }

    fn asset(href: &str) -> Value {
        json!({"type": ICECHUNK_MEDIA_TYPE, "href": href})
    }

    async fn discover_fake(
        root_url: &str,
        fetcher: Arc<FakeFetcher>,
    ) -> Result<Vec<CatalogEntry>, CatalogError> {
        let url = parse_https_url(root_url).unwrap();
        let fetcher: Arc<dyn Fetcher> = fetcher;
        discover_with_fetcher(root_url.to_owned(), url, &execution(), fetcher).await
    }

    #[test]
    fn redirect_status_is_a_transport_error_and_redacts_url_details() {
        let url = Url::parse("https://stac.example/catalog.json?token=secret").unwrap();
        let error = map_transport_error(&url, TransportError::HttpStatus(302));

        assert_eq!(error.code(), 4);
        assert!(error.message().contains("https://stac.example"));
        assert!(!error.message().contains("secret"));
    }

    #[tokio::test]
    async fn root_fetch_failure_uses_transport_code() {
        let root_url = "https://stac.example/catalog.json";
        let fake = Arc::new(FakeFetcher::new([(
            root_url.to_owned(),
            Err(CatalogError::Transport("offline".to_owned())),
        )]));

        let error = discover_fake(root_url, fake).await.unwrap_err();
        assert_eq!(error.code(), 4);
        assert!(matches!(error, CatalogError::Transport(_)));
    }

    #[tokio::test]
    async fn child_access_failure_propagates_instead_of_becoming_a_row() {
        let root_url = "https://stac.example/catalog.json";
        let child_url = "https://stac.example/child.json";
        let fake = Arc::new(FakeFetcher::new([
            (
                root_url.to_owned(),
                Ok(root(json!([{"rel": "child", "href": "child.json"}]))),
            ),
            (
                child_url.to_owned(),
                Err(CatalogError::Access("cancelled".to_owned())),
            ),
        ]));

        let error = discover_fake(root_url, fake).await.unwrap_err();
        assert_eq!(error.code(), 3);
        assert!(matches!(error, CatalogError::Access(_)));
    }

    #[tokio::test]
    async fn structurally_invalid_root_uses_catalog_code() {
        let root_url = "https://stac.example/catalog.json";
        let fake = Arc::new(FakeFetcher::new([(
            root_url.to_owned(),
            Ok(json!({"type": "Collection", "links": []})),
        )]));

        let error = discover_fake(root_url, fake).await.unwrap_err();
        assert_eq!(error.code(), 2);
        assert!(matches!(error, CatalogError::Catalog(_)));
    }

    #[tokio::test]
    async fn child_failure_keeps_unknown_row_and_redacts_query() {
        let root_url = "https://stac.example/catalog.json";
        let broken_url = "https://stac.example/meta/broken.json?token=secret";
        let good_url = "https://stac.example/meta/good.json";
        let fake = Arc::new(FakeFetcher::new([
            (
                root_url.to_owned(),
                Ok(root(json!([
                    {"rel": "child", "href": "./meta/broken.json?token=secret"},
                    {"rel": "child", "href": "./meta/good.json"}
                ]))),
            ),
            (
                broken_url.to_owned(),
                Err(CatalogError::Transport("not found".to_owned())),
            ),
            (
                good_url.to_owned(),
                Ok(collection("good", json!({"repo": asset("../repo/")}))),
            ),
        ]));

        let entries = discover_fake(root_url, fake).await.unwrap();
        assert_eq!(entries.len(), 2);
        let failed = entries
            .iter()
            .find(|entry| entry.collection_id.is_none())
            .unwrap();
        assert_eq!(failed.status, CatalogStatus::Unknown);
        assert!(failed
            .reason
            .as_deref()
            .unwrap()
            .contains("https://stac.example"));
        assert!(!failed.reason.as_deref().unwrap().contains("secret"));
        assert!(!format!("{failed:?}").contains("secret"));
        assert!(entries
            .iter()
            .any(|entry| entry.collection_id.as_deref() == Some("good")));
    }

    #[tokio::test]
    async fn duplicate_ids_from_different_documents_are_both_unknown() {
        let root_url = "https://stac.example/catalog.json";
        let first_url = "https://stac.example/a.json";
        let second_url = "https://stac.example/b.json";
        let fake = Arc::new(FakeFetcher::new([
            (
                root_url.to_owned(),
                Ok(root(json!([
                    {"rel": "child", "href": "a.json"},
                    {"rel": "child", "href": "b.json"}
                ]))),
            ),
            (
                first_url.to_owned(),
                Ok(collection("same", json!({"repo": asset("repo-a")}))),
            ),
            (
                second_url.to_owned(),
                Ok(collection("same", json!({"repo": asset("repo-b")}))),
            ),
        ]));

        let entries = discover_fake(root_url, fake).await.unwrap();
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|entry| {
            entry.status == CatalogStatus::Unknown
                && entry.repo_uri.is_none()
                && entry.reason.as_deref().unwrap().contains("same id")
        }));
    }

    #[tokio::test]
    async fn distinct_icechunk_asset_urls_are_ambiguous() {
        let root_url = "https://stac.example/catalog.json";
        let child_url = "https://stac.example/meta/collection.json";
        let fake = Arc::new(FakeFetcher::new([
            (
                root_url.to_owned(),
                Ok(root(
                    json!([{"rel": "child", "href": "meta/collection.json"}]),
                )),
            ),
            (
                child_url.to_owned(),
                Ok(collection(
                    "ambiguous",
                    json!({
                        "first": asset("../stores/current/"),
                        "second": asset("../stores/other/")
                    }),
                )),
            ),
        ]));

        let entries = discover_fake(root_url, fake).await.unwrap();
        assert_eq!(entries[0].status, CatalogStatus::Unknown);
        assert!(entries[0].repo_uri.is_none());
    }

    #[tokio::test]
    async fn relative_links_resolve_from_their_documents_and_nested_catalogs_are_skipped() {
        let root_url = "https://stac.example/catalog.json";
        let child_url = "https://stac.example/meta/42.json";
        let nested_url = "https://stac.example/meta/nested.json";
        let fake = Arc::new(FakeFetcher::new([
            (
                root_url.to_owned(),
                Ok(root(json!([
                    {"rel": "child", "href": "./meta/42.json"},
                    {"rel": "child", "href": "./meta/42.json"},
                    {"rel": "child", "href": "./meta/nested.json"}
                ]))),
            ),
            (
                child_url.to_owned(),
                Ok(collection(
                    "relative",
                    json!({"repo": asset("../stores/current/")}),
                )),
            ),
            (
                nested_url.to_owned(),
                Ok(root(json!([{"rel": "child", "href": "never.json"}]))),
            ),
        ]));

        let entries = discover_fake(root_url, Arc::clone(&fake)).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].repo_uri.as_deref(),
            Some("https://stac.example/stores/current/")
        );
        let requests = fake.requests();
        assert_eq!(requests.iter().filter(|url| *url == child_url).count(), 1);
        assert!(!requests.iter().any(|url| url.ends_with("never.json")));
    }

    #[test]
    fn published_wn3_directory_aliases_are_the_only_slash_variants_merged() {
        let url = Url::parse("https://stac.example/collection.json").unwrap();
        let resolve = |a: &str, b: &str| {
            collection_entry(
                url.as_str(),
                &url,
                collection(
                    "layers",
                    json!({
                        "icechunk": asset(a), "icechunk-https": asset(b)
                    }),
                ),
            )
            .unwrap()
            .unwrap()
            .repo_uri
        };
        let wn3 = "https://google-weathernext3.r2.dynamical.org/google-weathernext3-forecast-15-day-0-1-degree-virtual/v0.2.0.icechunk";
        assert_eq!(resolve(&format!("{wn3}/"), wn3).as_deref(), Some(wn3));
        assert_eq!(resolve("data.icechunk/", "data.icechunk"), None);
        assert_eq!(resolve(&format!("{wn3}/"), &format!("{wn3}?v=1")), None);
    }

    #[tokio::test]
    async fn asset_deduplication_preserves_trailing_slash() {
        let root_url = "https://stac.example/catalog.json";
        let child_url = "https://stac.example/meta/collection.json";
        let fake = Arc::new(FakeFetcher::new([
            (
                root_url.to_owned(),
                Ok(root(
                    json!([{"rel": "child", "href": "meta/collection.json"}]),
                )),
            ),
            (
                child_url.to_owned(),
                Ok(collection(
                    "deduped",
                    json!({
                        "first": asset("../stores/current/"),
                        "second": asset("https://stac.example/stores/current/")
                    }),
                )),
            ),
        ]));

        let entries = discover_fake(root_url, fake).await.unwrap();
        assert_eq!(entries[0].status, CatalogStatus::Candidate);
        assert_eq!(
            entries[0].repo_uri.as_deref(),
            Some("https://stac.example/stores/current/")
        );
    }

    #[tokio::test]
    async fn missing_cube_variables_returns_one_unknown_hint() {
        let root_url = "https://stac.example/catalog.json";
        let child_url = "https://stac.example/collection.json";
        let fake = Arc::new(FakeFetcher::new([
            (
                root_url.to_owned(),
                Ok(root(json!([{"rel": "child", "href": "collection.json"}]))),
            ),
            (
                child_url.to_owned(),
                Ok(collection("empty-metadata", json!({"repo": asset("repo")}))),
            ),
        ]));

        let entries = discover_fake(root_url, fake).await.unwrap();
        let hints = variables("empty-metadata", &entries);
        assert_eq!(hints.len(), 1);
        assert_eq!(hints[0].variable, None);
        assert_eq!(hints[0].status, CatalogStatus::Unknown);
    }

    #[tokio::test]
    async fn variables_extract_dimensions_unit_and_inherit_status() {
        let root_url = "https://stac.example/catalog.json";
        let child_url = "https://stac.example/collection.json";
        let mut document = collection("weather", json!({"repo": asset("repo")}));
        document["cube:variables"] = json!({
            "temperature": {"dimensions": ["time", "y", "x"], "unit": "K"},
            "humidity": {"dimensions": ["time"]}
        });
        let fake = Arc::new(FakeFetcher::new([
            (
                root_url.to_owned(),
                Ok(root(json!([{"rel": "child", "href": "collection.json"}]))),
            ),
            (child_url.to_owned(), Ok(document)),
        ]));

        let entries = discover_fake(root_url, fake).await.unwrap();
        let hints = variables("weather", &entries);
        let temperature = hints
            .iter()
            .find(|hint| hint.variable.as_deref() == Some("temperature"))
            .unwrap();
        assert_eq!(temperature.dimensions, ["time", "y", "x"]);
        assert_eq!(temperature.units.as_deref(), Some("K"));
        assert_eq!(temperature.status, CatalogStatus::Candidate);
        let humidity = hints
            .iter()
            .find(|hint| hint.variable.as_deref() == Some("humidity"))
            .unwrap();
        assert_eq!(humidity.units, None);
    }

    #[tokio::test]
    async fn discover_caps_child_concurrency_by_execution_max_in_flight() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        struct SlowCountingFetcher {
            root_url: String,
            active: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl Fetcher for SlowCountingFetcher {
            async fn fetch(
                &self,
                url: &Url,
                _execution: &ExecutionContext,
            ) -> Result<Value, CatalogError> {
                if url.as_str() == self.root_url {
                    let links: Vec<_> = (0..6)
                        .map(|i| json!({"rel": "child", "href": format!("col-{i}.json")}))
                        .collect();
                    return Ok(root(Value::Array(links)));
                }
                let now = self.active.fetch_add(1, Ordering::AcqRel) + 1;
                self.peak.fetch_max(now, Ordering::AcqRel);
                tokio::time::sleep(Duration::from_millis(25)).await;
                self.active.fetch_sub(1, Ordering::AcqRel);
                let id = url.path().trim_start_matches('/').trim_end_matches(".json");
                Ok(collection(id, json!({"repo": asset(id)})))
            }
        }

        let root_url = "https://stac.example/catalog.json";
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let fetcher: Arc<dyn Fetcher> = Arc::new(SlowCountingFetcher {
            root_url: root_url.to_owned(),
            active: Arc::clone(&active),
            peak: Arc::clone(&peak),
        });
        let runtime = TransportRuntime::new(TransportConfig {
            test_mode: true,
            ..TransportConfig::default()
        })
        .unwrap();
        let exec = runtime
            .start_execution_with_options(crate::transport::ExecutionOptions {
                request_timeout: Duration::from_secs(5),
                execution_timeout: Duration::from_secs(10),
                max_in_flight_requests: 2,
                request_max_retries: 0,
            })
            .unwrap();
        let url = parse_https_url(root_url).unwrap();
        let entries = discover_with_fetcher(root_url.to_owned(), url, &exec, fetcher)
            .await
            .unwrap();
        assert_eq!(entries.len(), 6);
        assert!(
            peak.load(Ordering::Acquire) <= 2,
            "catalog child concurrency exceeded max_in_flight_requests: peak={}",
            peak.load(Ordering::Acquire)
        );
    }
}
