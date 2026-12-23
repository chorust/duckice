//! Read-only Icechunk sessions bound to one execution (T020).
//!
//! Every scan opens its own session: the version (explicit snapshot or the
//! `main` tip) is resolved exactly once per execution and the resolved
//! snapshot id is kept for the output rows. Manifest preloading stays off.
//! Only the public WeatherNext 3 repositories may resolve virtual references,
//! through the same instrumented transport as their metadata.

use std::fmt;
use std::sync::Arc;

use icechunk::config::RepositoryConfig;
use icechunk::format::{IcechunkFormatErrorKind, SnapshotId};
use icechunk::refs::RefErrorKind;
use icechunk::repository::{Repository, RepositoryError, RepositoryErrorKind, VersionInfo};
use icechunk::session::Session;
use icechunk::storage::{Storage, StorageErrorKind};
#[cfg(test)]
use icechunk::config::ObjectStoreConfig;
#[cfg(test)]
use icechunk::virtual_chunks::VirtualChunkContainer;
use zarrs_icechunk::AsyncIcechunkStore;

use crate::transport::{new_https_storage, ExecutionContext, TransportError};

/// Errors raised while opening or reading a repository. Codes follow the FFI
/// contract: 4 transport, 5 snapshot, 6 layout, 11 internal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionError {
    /// Code 4: transport-level failure (timeout, interruption, bad response).
    Transport(String),
    /// Code 5: the requested version does not exist or cannot be resolved.
    Snapshot(String),
    /// Code 6: the repository/array layout is not supported.
    Layout(String),
    /// Code 11: an unexpected internal failure.
    Internal(String),
}

impl SessionError {
    pub fn code(&self) -> u32 {
        match self {
            Self::Transport(_) => 4,
            Self::Snapshot(_) => 5,
            Self::Layout(_) => 6,
            Self::Internal(_) => 11,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Transport(message)
            | Self::Snapshot(message)
            | Self::Layout(message)
            | Self::Internal(message) => message,
        }
    }
}

impl fmt::Display for SessionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} (code {})", self.message(), self.code())
    }
}

impl std::error::Error for SessionError {}

impl From<TransportError> for SessionError {
    fn from(error: TransportError) -> Self {
        Self::Transport(error.to_string())
    }
}

/// Redact every URL in `text` to its origin (scheme, host, port). Paths,
/// query strings and credentials never reach a diagnostic.
pub fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(scheme_end) = rest.find("://") {
        // The scheme starts after the last non-scheme character.
        let start = rest[..scheme_end]
            .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.'))
            .map(|i| i + 1)
            .unwrap_or(scheme_end);
        out.push_str(&rest[..start]);
        let tail = &rest[scheme_end + 3..];
        // Authority ends at the first path/query/fragment/whitespace.
        let authority_end = tail
            .find(|c: char| c == '/' || c == '?' || c == '#' || c.is_whitespace())
            .unwrap_or(tail.len());
        let authority = &tail[..authority_end];
        let host = authority.rsplit('@').next().unwrap_or(authority);
        out.push_str(&rest[start..scheme_end + 3]);
        out.push_str(host);
        let after = &tail[authority_end..];
        let url_end = after.find(char::is_whitespace).unwrap_or(after.len());
        out.push_str("<redacted>");
        rest = &after[url_end..];
    }
    out.push_str(rest);
    out
}

/// Map upstream error kinds to the public FFI categories and redact diagnostics.
fn classify(error: &RepositoryError, context: &str) -> SessionError {
    use IcechunkFormatErrorKind as Format;
    use RepositoryErrorKind as Repo;
    let kind = error.kind();
    let diagnostic = || {
        let redacted = redact(&kind.to_string());
        let message: String = redacted
            .lines()
            .next()
            .unwrap_or_default()
            .chars()
            .take(200)
            .collect();
        format!("{context}: {message}")
    };
    match kind {
        Repo::RepositoryDoesntExist
        | Repo::SnapshotNotFound { .. }
        | Repo::InvalidSnapshotId(_)
        | Repo::InvalidAsOfSpec { .. }
        | Repo::Tag(_)
        | Repo::Ref(RefErrorKind::RefNotFound(_))
        | Repo::FormatError(
            Format::SnapshotIdNotFound { .. }
            | Format::BranchNotFound { .. }
            | Format::TagNotFound { .. },
        ) => SessionError::Snapshot(diagnostic()),
        Repo::StorageError(StorageErrorKind::ObjectNotFound) => SessionError::Transport(format!(
            "{context}: a referenced object is missing from the repository"
        )),
        Repo::FormatError(_)
        | Repo::ConfigDeserializationError(_)
        | Repo::BadRepoVersion { .. } => SessionError::Layout(diagnostic()),
        _ => SessionError::Transport(diagnostic()),
    }
}

/// Which version of a repository a scan reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Version {
    /// Resolve the `main` branch tip once, at execution start.
    Main,
    /// An explicit snapshot id; never falls back to another version.
    Snapshot(String),
}

/// An open repository pinned to one snapshot.
pub struct OpenRepository {
    session: Arc<Session>,
    store: Arc<AsyncIcechunkStore>,
    snapshot_id: SnapshotId,
    repo_uri: String,
    is_wn3: bool,
    execution: ExecutionContext,
}

impl fmt::Debug for OpenRepository {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OpenRepository")
            .field("snapshot", &self.snapshot_id.to_string())
            .field("origin", &redact(&self.repo_uri))
            .finish_non_exhaustive()
    }
}

// Match the published HTTPS assets verbatim. A different path on the same
// bucket, a signed URL, or an unrelated catalog entry grants no access.
pub(crate) fn is_wn3_repository(uri: &str) -> bool {
    matches!(
        uri.strip_prefix("https://google-weathernext3.r2.dynamical.org/"),
        Some(
            "google-weathernext3-forecast-15-day-0-1-degree-virtual/v0.2.0.icechunk"
                | "google-weathernext3-forecast-15-day-0-05-degree-virtual/v0.2.0.icechunk"
                | "google-weathernext3-forecast-48-hour-0-1-degree-virtual/v0.1.0.icechunk"
                | "google-weathernext3-forecast-48-hour-0-05-degree-virtual/v0.1.0.icechunk"
        )
    )
}

/// Configuration layered on top of the persisted repository config.
fn duckice_repository_config() -> RepositoryConfig {
    // Preloading spawns detached tasks that outlive the handle; the plan
    // requires every request to be visible to the transport and cancelled
    // with the scan, so it stays off (`max_total_refs = 0` returns early
    // before any task is spawned in `Repository::preload_manifests`).
    RepositoryConfig {
        // Some(empty) replaces persisted containers, including named aliases,
        // headers and HTTP client options. None would inherit them.
        // WN3 virtual chunks are fetched directly via `transport::open_wn3_chunk_stream`
        // after explicit `is_wn3_repository` and `wn3_chunk_path` validation.
        virtual_chunk_containers: Some(Default::default()),
        manifest: Some(icechunk::config::ManifestConfig {
            preload: Some(icechunk::config::ManifestPreloadConfig {
                max_total_refs: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

impl OpenRepository {
    /// Open `repo_uri` and resolve `version` exactly once. Every storage
    /// request of this execution goes through `execution`'s instrumented
    /// transport.
    pub async fn open(
        repo_uri: &str,
        version: &Version,
        execution: &ExecutionContext,
    ) -> Result<Self, SessionError> {
        Self::open_with_cache(repo_uri, version, execution, None, 0).await
    }

    pub async fn open_with_cache(
        repo_uri: &str,
        version: &Version,
        execution: &ExecutionContext,
        meta_cache: Option<&Arc<crate::cache::MetaCache>>,
        meta_cache_bytes: u64,
    ) -> Result<Self, SessionError> {
        let base = repo_uri.strip_suffix('/').unwrap_or(repo_uri);
        if let (Some(cache), true) = (meta_cache, meta_cache_bytes > 0) {
            let explicit_snapshot = match version {
                Version::Snapshot(id) => Some(Arc::<str>::from(id.as_str())),
                // Version::Main MUST always resolve live tip from remote `/repo`.
                Version::Main => None,
            };
            execution.set_object_cache(crate::cache::ObjectCachePolicy {
                cache: Arc::clone(cache),
                repo_uri: Arc::from(base),
                max_bytes: meta_cache_bytes,
                explicit_snapshot,
            });
        } else {
            execution.clear_object_cache();
        }
        let version_info = match version {
            Version::Main => VersionInfo::BranchTipRef("main".to_string()),
            Version::Snapshot(id) => VersionInfo::SnapshotId(
                SnapshotId::try_from(id.as_str())
                    .map_err(|_| SessionError::Snapshot("invalid snapshot id".to_owned()))?,
            ),
        };
        let wn3 = is_wn3_repository(base);
        let storage = new_https_storage(if wn3 { base } else { repo_uri }, execution)?;
        let storage: Arc<dyn Storage + Send + Sync> = Arc::new(storage);
        let repository = Repository::open(storage)
            .config(duckice_repository_config())
            .execute()
            .await
            .map_err(|error| classify(&error, "opening repository"))?;
        let session = repository
            .readonly_session(&version_info)
            .await
            .map_err(|error| classify(&error, "opening session"))?;
        // Read the ID from the session that supplies the data. A branch can
        // advance independently of this execution after the session opens.
        let snapshot_id = session.snapshot_id().clone();
        // `Session` is `Clone`; the store and the handle share one snapshot.
        let store_session = session.clone();
        Ok(Self {
            session: Arc::new(session),
            store: Arc::new(AsyncIcechunkStore::new(store_session)),
            snapshot_id,
            repo_uri: repo_uri.to_owned(),
            is_wn3: wn3,
            execution: execution.clone(),
        })
    }

    pub fn is_wn3(&self) -> bool {
        self.is_wn3
    }

    pub fn execution(&self) -> &ExecutionContext {
        &self.execution
    }

    pub fn snapshot_id(&self) -> &SnapshotId {
        &self.snapshot_id
    }

    pub fn repo_uri(&self) -> &str {
        &self.repo_uri
    }

    pub fn store(&self) -> Arc<AsyncIcechunkStore> {
        Arc::clone(&self.store)
    }

    pub fn session(&self) -> Arc<Session> {
        Arc::clone(&self.session)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn virtual_access_is_bound_to_published_wn3_assets() {
        let origin = "https://google-weathernext3.r2.dynamical.org";
        let path = "google-weathernext3-forecast-15-day-0-1-degree-virtual/v0.2.0.icechunk";
        assert!(is_wn3_repository(&format!("{origin}/{path}")));
        for uri in [
            format!("{origin}.example/{path}"),
            format!("{origin}@example.org/{path}"),
            format!("{origin}:4430/{path}"),
            format!("{origin}/other/{path}"),
            format!("{origin}/{path}/other"),
            format!("{origin}/{path}?token=secret"),
            format!("{origin}/{path}#fragment"),
        ] {
            assert!(!is_wn3_repository(&uri), "{uri}");
        }
    }

    #[test]
    fn persisted_virtual_hosts_headers_and_aliases_are_never_inherited() {
        use crate::transport::WN3_CHUNK_PREFIX;
        let mut persisted = RepositoryConfig::default();
        for (name, prefix) in [
            ("other", "https://other.test/"),
            ("alias", WN3_CHUNK_PREFIX),
        ] {
            let mut http = icechunk::config::HttpConfig::default();
            http.headers.insert("authorization".into(), "secret".into());
            http.opts.insert("allow_http".into(), "true".into());
            persisted
                .set_virtual_chunk_container(
                    VirtualChunkContainer::new_named(
                        name.into(),
                        prefix.into(),
                        ObjectStoreConfig::Http(http),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let merged = persisted.merge(duckice_repository_config());
        assert_eq!(merged.virtual_chunk_containers().count(), 0);
    }

    #[test]
    fn redact_strips_paths_queries_and_credentials() {
        assert_eq!(
            redact("GET https://user:pw@example.test/a/b?token=secret failed"),
            "GET https://example.test<redacted> failed"
        );
        assert_eq!(
            redact("see http://127.0.0.1:1234/objects/x and https://h/y?z=1 end"),
            "see http://127.0.0.1:1234<redacted> and https://h<redacted> end"
        );
        assert_eq!(
            redact("https://h/p?token=a,b=c done"),
            "https://h<redacted> done"
        );
        assert_eq!(redact("no urls here"), "no urls here");
    }

    #[test]
    fn classify_maps_snapshot_and_transport() {
        let transport = RepositoryError::capture(RepositoryErrorKind::IOError(
            std::io::Error::other("connection reset"),
        ));
        assert!(matches!(
            classify(&transport, "x"),
            SessionError::Transport(_)
        ));
        let missing = RepositoryError::capture(RepositoryErrorKind::StorageError(
            StorageErrorKind::ObjectNotFound,
        ));
        assert!(matches!(
            classify(&missing, "x"),
            SessionError::Transport(_)
        ));
        let snapshot =
            RepositoryError::capture(RepositoryErrorKind::InvalidSnapshotId("invalid".into()));
        assert!(matches!(
            classify(&snapshot, "resolving version"),
            SessionError::Snapshot(_)
        ));
        let message = classify(&snapshot, "resolving version").to_string();
        assert!(!message.contains("ICError"), "{message}");
    }

    #[test]
    fn codes_match_the_ffi_contract() {
        assert_eq!(SessionError::Transport(String::new()).code(), 4);
        assert_eq!(SessionError::Snapshot(String::new()).code(), 5);
        assert_eq!(SessionError::Layout(String::new()).code(), 6);
        assert_eq!(SessionError::Internal(String::new()).code(), 11);
    }
}
