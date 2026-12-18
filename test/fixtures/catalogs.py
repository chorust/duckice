"""Deterministic loopback STAC fixtures for catalog discovery tests.

Run ``python3 test/fixtures/catalogs.py --check`` for the standard-library-only
self-check. The fixture serves HTTPS documents on 127.0.0.1 and never makes
outbound requests.
"""

from __future__ import annotations

import argparse
import copy
import ipaddress
import json
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Iterator, Mapping


CATALOG_A_PATH = "/catalog-a/catalog.json"
CATALOG_B_PATH = "/catalog-b/catalog.json"
CATALOG_ROOT_FAILURE_PATH = "/catalog-root-failure/catalog.json"
CATALOG_PARTIAL_FAILURE_PATH = "/catalog-partial-failure/catalog.json"
PARTIAL_GOOD_CHILD_PATH = "/catalog-partial-failure/meta/good.json"
PARTIAL_FAILED_CHILD_PATH = "/catalog-partial-failure/meta/unavailable.json"
SHARED_COLLECTION_ID = "same-collection"
AMBIGUOUS_COLLECTION_ID = "ambiguous-collection"
MALFORMED_CHILD_PATH = "/catalog-a/meta/malformed.json"
NESTED_HIDDEN_COLLECTION_PATH = "/catalog-a/meta/nested/hidden.json"
SLOW_CHILD_COUNT = 8
_CERTIFICATE_DIR = Path(__file__).resolve().parent / "certs"
_CA_CERTIFICATE_PATH = _CERTIFICATE_DIR / "ca.pem"
_SERVER_CERTIFICATE_PATH = _CERTIFICATE_DIR / "server.pem"
_SERVER_KEY_PATH = _CERTIFICATE_DIR / "server-key.pem"

ICECHUNK_MEDIA_TYPE = "application/x-icechunk"
_MALFORMED_CHILD_BODY = b'{"type":"Collection","id":"malformed",'


def _collection(
    collection_id: str,
    *,
    title: str,
    version: str,
    repo_hrefs: Mapping[str, str],
    variables: Mapping[str, object] | None = None,
    backup_keys: frozenset[str] = frozenset(),
) -> dict[str, object]:
    assets: dict[str, dict[str, object]] = {}
    for key, href in repo_hrefs.items():
        asset: dict[str, object] = {
            "href": href,
            "type": ICECHUNK_MEDIA_TYPE,
            "title": key,
        }
        if key in backup_keys:
            asset["roles"] = ["backup"]
        assets[key] = asset

    document: dict[str, object] = {
        "type": "Collection",
        "stac_version": "1.1.0",
        "id": collection_id,
        "title": title,
        "description": f"Deterministic fixture for {title}.",
        "version": version,
        "license": "proprietary",
        "extent": {
            "spatial": {"bbox": [[-180.0, -90.0, 180.0, 90.0]]},
            "temporal": {"interval": [["2025-01-01T00:00:00Z", None]]},
        },
        "links": [],
        "assets": assets,
    }
    if variables is not None:
        document["cube:variables"] = copy.deepcopy(dict(variables))
    return document


def _variables(name: str, unit: str) -> dict[str, object]:
    return {
        name: {
            "dimensions": ["init_time", "lead_time", "latitude", "longitude"],
            "type": "data",
            "unit": unit,
        },
        "lead_time": {
            "dimensions": ["lead_time"],
            "type": "other",
            "unit": "seconds",
        },
    }


def build_documents(slow_child_count: int = SLOW_CHILD_COUNT) -> dict[str, dict[str, object]]:
    """Build fresh, deterministic JSON documents keyed by their served paths.

    ``MALFORMED_CHILD_PATH`` is intentionally served as invalid JSON by the
    HTTP fixture and therefore is not included in this mapping.
    """
    if slow_child_count < 1:
        raise ValueError("slow_child_count must be at least one")

    a_links: list[dict[str, str]] = [
        # T038 contract ids.
        {"rel": "child", "href": "./meta/candidate.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/unsupported.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/ambiguous-assets.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/duplicate-id-first.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/duplicate-id-second.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/no-variable-description.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/shared.json", "type": "application/json"},
        # A repeated href exercises child-link deduplication.
        {"rel": "child", "href": "./meta/shared.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/duplicate-repository.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/ambiguous-repositories.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/ambiguous-id-first.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/ambiguous-id-second.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/malformed.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/nested/catalog.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/backup-only.json", "type": "application/json"},
        {"rel": "child", "href": "./meta/missing-variable-description.json", "type": "application/json"},
    ]
    a_links.extend(
        {
            "rel": "child",
            "href": f"./meta/slow/child-{index}.json",
            "type": "application/json",
        }
        for index in range(slow_child_count)
    )

    documents: dict[str, dict[str, object]] = {
        CATALOG_A_PATH: {
            "type": "Catalog",
            "stac_version": "1.1.0",
            "id": "fixture-catalog-a",
            "description": "Catalog A; all child links are relative to this document.",
            "links": a_links,
        },
        CATALOG_B_PATH: {
            "type": "Catalog",
            "stac_version": "1.1.0",
            "id": "fixture-catalog-b",
            "description": "Catalog B; same collection ID, independent content.",
            "links": [
                {"rel": "child", "href": "./meta/shared.json", "type": "application/json"},
                {"rel": "child", "href": "./meta/candidate.json", "type": "application/json"},
            ],
        },
        CATALOG_PARTIAL_FAILURE_PATH: {
            "type": "Catalog",
            "stac_version": "1.1.0",
            "id": "fixture-catalog-partial-failure",
            "description": "One direct Collection succeeds while a distinct child returns HTTP 503.",
            "links": [
                {"rel": "child", "href": "./meta/candidate.json", "type": "application/json"},
                {"rel": "child", "href": "./meta/unavailable.json?token=t038-secret", "type": "application/json"},
            ],
        },
        PARTIAL_GOOD_CHILD_PATH: _collection(
            "partial-good-collection",
            title="Good direct child beside a failed child",
            version="partial-v1",
            repo_hrefs={"partial-storage-key": "../../stores/partial-good/"},
            variables=_variables("partial_variable", "unit-partial"),
        ),
        "/catalog-a/meta/shared.json": _collection(
            SHARED_COLLECTION_ID,
            title="Shared collection from catalog A",
            version="a-v1",
            repo_hrefs={
                "forecast-store-arbitrary-key": "../stores/catalog-a/",
                "cold-standby": "../stores/./catalog-a/",
            },
            variables=_variables("temperature_2m", "degree_Celsius"),
            backup_keys=frozenset({"cold-standby"}),
        ),
        "/catalog-b/meta/shared.json": _collection(
            SHARED_COLLECTION_ID,
            title="Shared collection from catalog B",
            version="b-v9",
            repo_hrefs={"provider-specific-object-key": "../stores/catalog-b/"},
            variables=_variables("dewpoint_2m", "K"),
        ),
        # T038 contract collections.
        "/catalog-a/meta/candidate.json": _collection(
            "candidate",
            title="Contract candidate",
            version="c-v1",
            # One repository repeated under two arbitrary keys: deduplicated to a single candidate.
            repo_hrefs={"weather-store": "../stores/candidate-a/", "mirror": "../stores/./candidate-a/"},
            variables={
                "temperature_2m": {
                    "dimensions": ["init_time", "lead_time", "latitude", "longitude"],
                    "type": "data",
                    "unit": "K",
                },
                "wind_speed_10m": {
                    "dimensions": ["init_time", "lead_time", "latitude", "longitude"],
                    "type": "data",
                },
            },
        ),
        "/catalog-b/meta/candidate.json": _collection(
            "candidate",
            title="Contract candidate (catalog B)",
            version="c-b1",
            repo_hrefs={"weather-store": "../stores/candidate-b/"},
            variables={
                "temperature_2m": {
                    "dimensions": ["init_time", "lead_time", "latitude", "longitude"],
                    "type": "data",
                    "unit": "degC",
                },
            },
        ),
        "/catalog-partial-failure/meta/candidate.json": _collection(
            "candidate",
            title="Contract candidate (partial catalog)",
            version="c-p1",
            repo_hrefs={"weather-store": "../../stores/candidate-partial/"},
            variables={
                "temperature_2m": {
                    "dimensions": ["init_time", "lead_time", "latitude", "longitude"],
                    "type": "data",
                    "unit": "K",
                },
                "wind_speed_10m": {
                    "dimensions": ["init_time", "lead_time", "latitude", "longitude"],
                    "type": "data",
                },
            },
        ),
        "/catalog-a/meta/unsupported.json": _collection(
            "unsupported",
            title="No Icechunk asset at all",
            version="1",
            repo_hrefs={},
            variables=_variables("temperature_2m", "K"),
        ),
        "/catalog-a/meta/ambiguous-assets.json": _collection(
            "ambiguous-assets",
            title="Two distinct repository URLs",
            version="1",
            repo_hrefs={"first": "../stores/ambiguous-a/", "second": "../stores/ambiguous-b/"},
            variables=_variables("temperature_2m", "K"),
        ),
        "/catalog-a/meta/duplicate-id-first.json": _collection(
            "duplicate-id",
            title="First document with duplicate-id",
            version="1",
            repo_hrefs={"only": "../stores/duplicate-id-first/"},
        ),
        "/catalog-a/meta/duplicate-id-second.json": _collection(
            "duplicate-id",
            title="Second document with duplicate-id",
            version="2",
            repo_hrefs={"only": "../stores/duplicate-id-second/"},
        ),
        "/catalog-a/meta/no-variable-description.json": _collection(
            "no-variable-description",
            title="Unique asset, no cube:variables, no title/license",
            version="1",
            repo_hrefs={"opaque-storage-key": "../stores/no-variable-description-a/"},
        ),
        "/catalog-a/meta/duplicate-repository.json": _collection(
            "duplicate-repository",
            title="Duplicate references to one repository",
            version="1",
            repo_hrefs={
                "primary-object": "../stores/duplicate/",
                "replica-backup": "../stores/./duplicate/",
            },
            backup_keys=frozenset({"replica-backup"}),
        ),
        "/catalog-a/meta/ambiguous-repositories.json": _collection(
            "ambiguous-repositories",
            title="Two distinct repositories in one document",
            version="1",
            repo_hrefs={
                "primary-object": "../stores/ambiguous-primary/",
                "secondary-object": "../stores/ambiguous-secondary/",
            },
        ),
        "/catalog-a/meta/ambiguous-id-first.json": _collection(
            AMBIGUOUS_COLLECTION_ID,
            title="First document declaring an ambiguous ID",
            version="first",
            repo_hrefs={"first-repository-key": "../stores/ambiguous-id-first/"},
            variables=_variables("first_variable", "unit-a"),
        ),
        "/catalog-a/meta/ambiguous-id-second.json": _collection(
            AMBIGUOUS_COLLECTION_ID,
            title="Second document declaring an ambiguous ID",
            version="second",
            repo_hrefs={"second-repository-key": "../stores/ambiguous-id-second/"},
            variables=_variables("second_variable", "unit-b"),
        ),
        "/catalog-a/meta/nested/catalog.json": {
            "type": "Catalog",
            "stac_version": "1.1.0",
            "id": "nested-catalog",
            "description": "Must be skipped by direct-child discovery.",
            "links": [
                {"rel": "child", "href": "./hidden.json", "type": "application/json"}
            ],
        },
        NESTED_HIDDEN_COLLECTION_PATH: _collection(
            "nested-hidden-collection",
            title="Must not be discovered through the nested Catalog",
            version="hidden",
            repo_hrefs={"hidden-object-key": "../../stores/hidden/"},
            variables=_variables("hidden_variable", "unit-hidden"),
        ),
        "/catalog-a/meta/backup-only.json": _collection(
            "backup-only",
            title="Only a backup repository asset is available",
            version="1",
            repo_hrefs={"standby-storage-key": "../stores/backup-only/"},
            variables=_variables("backup_variable", "unit-backup"),
            backup_keys=frozenset({"standby-storage-key"}),
        ),
        "/catalog-a/meta/missing-variable-description.json": _collection(
            "missing-variable-description",
            title="Collection without cube:variables",
            version="1",
            repo_hrefs={"opaque-storage-key": "../stores/no-variable-description/"},
        ),
    }

    for key in ("/catalog-a/meta/no-variable-description.json",):
        for field in ("title", "license", "grid_hint", "time_axes"):
            documents[key].pop(field, None)

    shared_a = documents["/catalog-a/meta/shared.json"]
    shared_a_assets = shared_a["assets"]
    assert isinstance(shared_a_assets, dict)
    shared_a_assets["icechunk-https"] = {
        "href": "../stores/wrong-media-type/",
        "type": "application/json",
    }

    for index in range(slow_child_count):
        path = f"/catalog-a/meta/slow/child-{index}.json"
        documents[path] = _collection(
            f"slow-child-{index}",
            title=f"Slow child {index}",
            version="1",
            repo_hrefs={f"slow-storage-{index}": f"../../stores/slow/{index}/"},
            variables=_variables(f"slow_variable_{index}", "unit-slow"),
        )
    return documents


@dataclass(frozen=True)
class FixtureRequest:
    """One inbound HTTP request observed by the local fixture server."""

    method: str
    path: str
    client_ip: str


class _SlowChildGate:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._blocked = False
        self._active = 0
        self._maximum_active = 0

    @contextmanager
    def slot(self) -> Iterator[None]:
        with self._condition:
            self._active += 1
            self._maximum_active = max(self._maximum_active, self._active)
            self._condition.notify_all()
            while self._blocked:
                self._condition.wait()
        try:
            yield
        finally:
            with self._condition:
                self._active -= 1
                self._condition.notify_all()

    def pause(self) -> None:
        with self._condition:
            self._blocked = True

    def release(self) -> None:
        with self._condition:
            self._blocked = False
            self._condition.notify_all()

    def wait_for_active(self, count: int, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        with self._condition:
            while self._active < count:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(remaining)
            return True

    @property
    def active(self) -> int:
        with self._condition:
            return self._active

    @property
    def maximum_active(self) -> int:
        with self._condition:
            return self._maximum_active


class _FixtureHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, fixture: DualCatalogFixture, port: int) -> None:
        super().__init__(("127.0.0.1", port), _CatalogHandler)
        self.fixture = fixture


class _CatalogHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    @property
    def fixture(self) -> DualCatalogFixture:
        return self.server.fixture  # type: ignore[attr-defined,no-any-return]

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        parsed = urllib.parse.urlsplit(self.path)
        self.fixture._record_request("GET", self.path, self.client_address[0])

        if parsed.path.startswith("/catalog-a/meta/slow/"):
            with self.fixture._slow_gate.slot():
                self._send_fixture_response(parsed.path)
            return
        self._send_fixture_response(parsed.path)

    def _send_fixture_response(self, path: str) -> None:
        response = self.fixture._response_for(path)
        if response is None:
            self._send(404, b"not found\n", "text/plain; charset=utf-8")
            return
        status, body, content_type = response
        self._send(status, body, content_type)

    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, format: str, *args: object) -> None:
        return


class DualCatalogFixture:
    """Serve isolated STAC catalogs and controllable slow children on loopback.

    Start with a ``with`` statement. ``catalog_a_url`` and ``catalog_b_url``
    point to separate HTTPS roots that each contain ``same-collection`` with
    distinct metadata and repository hrefs. The fixture only binds 127.0.0.1.
    """

    def __init__(self, *, port: int = 0, slow_child_count: int = SLOW_CHILD_COUNT) -> None:
        if not 0 <= port <= 65535:
            raise ValueError("port must be between 0 and 65535")
        if slow_child_count < 1:
            raise ValueError("slow_child_count must be at least one")
        if not ipaddress.ip_address("127.0.0.1").is_loopback:
            raise RuntimeError("fixture host must be loopback")

        self._port = port
        self._documents = build_documents(slow_child_count)
        self._slow_child_count = slow_child_count
        self._slow_gate = _SlowChildGate()
        self._requests: list[FixtureRequest] = []
        self._request_lock = threading.Lock()
        self._server: _FixtureHTTPServer | None = None
        self._server_thread: threading.Thread | None = None

    def __enter__(self) -> DualCatalogFixture:
        self.start()
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    def start(self) -> None:
        if self._server is not None:
            raise RuntimeError("fixture server is already running")
        server = _FixtureHTTPServer(self, self._port)
        bound_ip = ipaddress.ip_address(server.server_address[0])
        if not bound_ip.is_loopback:
            server.server_close()
            raise RuntimeError("fixture server must bind to a loopback address")
        tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls_context.load_cert_chain(
            certfile=str(_SERVER_CERTIFICATE_PATH),
            keyfile=str(_SERVER_KEY_PATH),
        )
        server.socket = tls_context.wrap_socket(server.socket, server_side=True)
        self._server = server
        self._server_thread = threading.Thread(
            target=server.serve_forever,
            name="duckice-catalog-fixture",
            daemon=True,
        )
        self._server_thread.start()

    def close(self) -> None:
        self.release_slow_children()
        server, self._server = self._server, None
        thread, self._server_thread = self._server_thread, None
        if server is None:
            return
        server.shutdown()
        server.server_close()
        if thread is not None:
            thread.join(timeout=5)
            if thread.is_alive():
                raise RuntimeError("fixture server thread did not stop")

    @property
    def base_url(self) -> str:
        if self._server is None:
            raise RuntimeError("fixture server is not running")
        return f"https://127.0.0.1:{self._server.server_address[1]}"

    @property
    def ca_certificate_path(self) -> str:
        """Absolute path to the CA certificate that signs the local HTTPS server."""
        return str(_CA_CERTIFICATE_PATH)

    @property
    def catalog_a_url(self) -> str:
        return self.base_url + CATALOG_A_PATH

    @property
    def catalog_b_url(self) -> str:
        return self.base_url + CATALOG_B_PATH

    @property
    def catalog_root_failure_url(self) -> str:
        """Root URL that deterministically responds with HTTP 503."""
        return self.base_url + CATALOG_ROOT_FAILURE_PATH

    @property
    def catalog_partial_failure_url(self) -> str:
        """Catalog with one good direct Collection and one HTTP 503 child."""
        return self.base_url + CATALOG_PARTIAL_FAILURE_PATH

    @property
    def slow_child_urls(self) -> tuple[str, ...]:
        return tuple(
            self.url_for(f"/catalog-a/meta/slow/child-{index}.json")
            for index in range(self._slow_child_count)
        )

    @property
    def documents(self) -> Mapping[str, dict[str, object]]:
        """Return a deep copy of the valid JSON documents keyed by URL path."""
        return copy.deepcopy(self._documents)

    @property
    def request_log(self) -> tuple[FixtureRequest, ...]:
        with self._request_lock:
            return tuple(self._requests)

    @property
    def slow_children_active(self) -> int:
        return self._slow_gate.active

    @property
    def max_slow_children_active(self) -> int:
        return self._slow_gate.maximum_active

    def url_for(self, path: str) -> str:
        if not path.startswith("/") or path.startswith("//"):
            raise ValueError("path must be an absolute local URL path")
        return self.base_url + path

    def request_count(self, path_prefix: str | None = None) -> int:
        requests = self.request_log
        if path_prefix is None:
            return len(requests)
        return sum(
            1
            for request in requests
            if urllib.parse.urlsplit(request.path).path.startswith(path_prefix)
        )

    def pause_slow_children(self) -> None:
        """Hold slow-child responses until ``release_slow_children`` is called."""
        self._slow_gate.pause()

    def wait_for_slow_children(self, count: int, timeout: float = 5.0) -> bool:
        """Wait until at least ``count`` slow-child requests are held or active."""
        if count < 0:
            raise ValueError("count must be non-negative")
        return self._slow_gate.wait_for_active(count, timeout)

    def release_slow_children(self) -> None:
        """Allow currently held and future slow-child requests to finish."""
        self._slow_gate.release()

    def _record_request(self, method: str, path: str, client_ip: str) -> None:
        with self._request_lock:
            self._requests.append(FixtureRequest(method=method, path=path, client_ip=client_ip))

    def _response_for(self, path: str) -> tuple[int, bytes, str] | None:
        if path == CATALOG_ROOT_FAILURE_PATH:
            return (
                503,
                b'{"type":"ServiceUnavailable","error":"fixture catalog root unavailable"}',
                "application/json",
            )
        if path == PARTIAL_FAILED_CHILD_PATH:
            return (
                503,
                b'{"type":"ServiceUnavailable","error":"fixture child unavailable"}',
                "application/json",
            )
        if path == MALFORMED_CHILD_PATH:
            return 200, _MALFORMED_CHILD_BODY, "application/json"
        document = self._documents.get(path)
        if document is None:
            return None
        body = json.dumps(
            document,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return 200, body, "application/json"


def _local_get(
    url: str,
    ssl_context: ssl.SSLContext,
    timeout: float = 5.0,
) -> tuple[int, bytes]:
    """Fetch only literal loopback HTTPS URLs, bypassing configured proxies."""
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or parsed.username or parsed.password:
        raise ValueError("self-check permits only anonymous loopback HTTPS URLs")
    if parsed.hostname is None or not ipaddress.ip_address(parsed.hostname).is_loopback:
        raise ValueError("self-check permits only loopback HTTPS URLs")
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ssl_context),
    )
    request = urllib.request.Request(url, headers={"Connection": "close"})
    try:
        with opener.open(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def _get_json(url: str, ssl_context: ssl.SSLContext) -> dict[str, object]:
    status, body = _local_get(url, ssl_context)
    assert status == 200, f"expected HTTP 200 for {url}, got {status}"
    value = json.loads(body)
    assert isinstance(value, dict)
    return value


def _child_url(catalog_url: str, child_link: Mapping[str, object]) -> str:
    href = child_link["href"]
    assert isinstance(href, str)
    return urllib.parse.urljoin(catalog_url, href)


def _asset_repo_urls(collection_url: str, collection: Mapping[str, object]) -> list[str]:
    assets = collection["assets"]
    assert isinstance(assets, dict)
    urls: list[str] = []
    for asset in assets.values():
        assert isinstance(asset, dict)
        if asset.get("type") == ICECHUNK_MEDIA_TYPE:
            href = asset.get("href")
            assert isinstance(href, str)
            urls.append(urllib.parse.urljoin(collection_url, href))
    return urls


def _self_check() -> None:
    first_documents = build_documents()
    second_documents = build_documents()
    assert first_documents == second_documents, "fixture document generation is not deterministic"
    assert build_documents(2) != build_documents(3), "slow child count must affect root documents"
    assert MALFORMED_CHILD_PATH not in first_documents

    with DualCatalogFixture() as fixture:
        assert ipaddress.ip_address(urllib.parse.urlsplit(fixture.base_url).hostname or "").is_loopback
        ssl_context = ssl.create_default_context(cafile=fixture.ca_certificate_path)
        assert ssl_context.verify_mode == ssl.CERT_REQUIRED and ssl_context.check_hostname
        assert len(ssl_context.get_ca_certs()) == 1, "self-check must trust only the fixture CA"

        def local_get(url: str) -> tuple[int, bytes]:
            return _local_get(url, ssl_context)

        def get_json(url: str) -> dict[str, object]:
            return _get_json(url, ssl_context)

        root_a = get_json(fixture.catalog_a_url)
        root_b = get_json(fixture.catalog_b_url)
        links_a = root_a["links"]
        links_b = root_b["links"]
        assert isinstance(links_a, list) and isinstance(links_b, list)
        assert root_a["type"] == "Catalog" and root_b["type"] == "Catalog"

        root_failure_status, root_failure_body = local_get(fixture.catalog_root_failure_url)
        assert root_failure_status == 503
        root_failure = json.loads(root_failure_body)
        assert root_failure["type"] == "ServiceUnavailable"

        partial_root = get_json(fixture.catalog_partial_failure_url)
        assert partial_root["type"] == "Catalog"
        partial_links = partial_root["links"]
        assert isinstance(partial_links, list) and len(partial_links) == 2
        partial_urls = [
            _child_url(fixture.catalog_partial_failure_url, link)
            for link in partial_links
            if isinstance(link, dict)
        ]
        assert len(partial_urls) == 2 and partial_urls[0] != partial_urls[1]
        partial_good_url = next(url for url in partial_urls if urllib.parse.urlsplit(url).path.endswith("/candidate.json"))
        partial_failed_url = next(url for url in partial_urls if urllib.parse.urlsplit(url).path == PARTIAL_FAILED_CHILD_PATH)
        assert "t038-secret" in partial_failed_url
        partial_good = get_json(partial_good_url)
        assert partial_good["type"] == "Collection"
        assert partial_good["id"] == "candidate"
        partial_failed_status, partial_failed_body = local_get(partial_failed_url)
        assert partial_failed_status == 503
        partial_failed = json.loads(partial_failed_body)
        assert partial_failed["type"] == "ServiceUnavailable"

        shared_a_links = [link for link in links_a if isinstance(link, dict) and link.get("href") == "./meta/shared.json"]
        assert len(shared_a_links) == 2, "root should provide a duplicate relative child link"
        shared_a_url = _child_url(fixture.catalog_a_url, shared_a_links[0])
        shared_b_url = _child_url(fixture.catalog_b_url, links_b[0])
        shared_a = get_json(shared_a_url)
        shared_b = get_json(shared_b_url)
        assert shared_a["id"] == shared_b["id"] == SHARED_COLLECTION_ID
        assert shared_a["title"] != shared_b["title"]
        assert shared_a["version"] != shared_b["version"]
        assert "temperature_2m" in shared_a["cube:variables"]
        assert "dewpoint_2m" in shared_b["cube:variables"]
        repos_a = _asset_repo_urls(shared_a_url, shared_a)
        repos_b = _asset_repo_urls(shared_b_url, shared_b)
        assert len(set(repos_a)) == 1 and len(set(repos_b)) == 1
        assert repos_a[0] != repos_b[0], "relative hrefs must resolve against each collection document"
        shared_a_assets = shared_a["assets"]
        assert isinstance(shared_a_assets, dict)
        assert "forecast-store-arbitrary-key" in shared_a_assets
        assert "cold-standby" in shared_a_assets
        assert shared_a_assets["cold-standby"]["roles"] == ["backup"]
        assert shared_a_assets["icechunk-https"]["type"] == "application/json"
        assert len(repos_a) == 2, "an Icechunk-like asset key with the wrong media type is not a candidate"

        duplicate_link = next(
            link for link in links_a
            if isinstance(link, dict) and link.get("href") == "./meta/duplicate-repository.json"
        )
        duplicate_url = _child_url(fixture.catalog_a_url, duplicate_link)
        duplicate_document = get_json(duplicate_url)
        duplicate_candidates = _asset_repo_urls(duplicate_url, duplicate_document)
        assert len(duplicate_candidates) == 2
        assert len(set(duplicate_candidates)) == 1, "duplicate assets must resolve to one repository"

        ambiguous_link = next(
            link for link in links_a
            if isinstance(link, dict) and link.get("href") == "./meta/ambiguous-repositories.json"
        )
        ambiguous_url = _child_url(fixture.catalog_a_url, ambiguous_link)
        ambiguous_document = get_json(ambiguous_url)
        assert len(set(_asset_repo_urls(ambiguous_url, ambiguous_document))) == 2

        ambiguous_id_links = [
            link for link in links_a
            if isinstance(link, dict)
            and link.get("href") in ("./meta/ambiguous-id-first.json", "./meta/ambiguous-id-second.json")
        ]
        ambiguous_id_docs = [
            get_json(_child_url(fixture.catalog_a_url, link)) for link in ambiguous_id_links
        ]
        assert [document["id"] for document in ambiguous_id_docs] == [
            AMBIGUOUS_COLLECTION_ID,
            AMBIGUOUS_COLLECTION_ID,
        ]
        ambiguous_id_repos = [
            _asset_repo_urls(_child_url(fixture.catalog_a_url, link), document)[0]
            for link, document in zip(ambiguous_id_links, ambiguous_id_docs)
        ]
        assert len(set(ambiguous_id_repos)) == 2

        malformed_status, malformed_body = local_get(fixture.url_for(MALFORMED_CHILD_PATH))
        assert malformed_status == 200
        try:
            json.loads(malformed_body)
        except json.JSONDecodeError:
            pass
        else:
            raise AssertionError("malformed child unexpectedly parsed as JSON")

        nested_link = next(
            link for link in links_a
            if isinstance(link, dict) and link.get("href") == "./meta/nested/catalog.json"
        )
        nested_url = _child_url(fixture.catalog_a_url, nested_link)
        nested_document = get_json(nested_url)
        assert nested_document["type"] == "Catalog"
        nested_children = nested_document["links"]
        assert isinstance(nested_children, list)
        hidden_url = _child_url(nested_url, nested_children[0])
        hidden_path = urllib.parse.urlsplit(hidden_url).path
        assert hidden_path == NESTED_HIDDEN_COLLECTION_PATH
        assert fixture.request_count(hidden_path) == 0, "self-check must not follow nested Catalog links"

        backup_link = next(
            link for link in links_a
            if isinstance(link, dict) and link.get("href") == "./meta/backup-only.json"
        )
        backup_url = _child_url(fixture.catalog_a_url, backup_link)
        backup_document = get_json(backup_url)
        backup_assets = backup_document["assets"]
        assert isinstance(backup_assets, dict) and len(backup_assets) == 1
        backup_asset = next(iter(backup_assets.values()))
        assert isinstance(backup_asset, dict) and backup_asset.get("roles") == ["backup"]
        assert backup_asset.get("type") == ICECHUNK_MEDIA_TYPE

        missing_variables_link = next(
            link for link in links_a
            if isinstance(link, dict)
            and link.get("href") == "./meta/missing-variable-description.json"
        )
        missing_variables = get_json(_child_url(fixture.catalog_a_url, missing_variables_link))
        assert "cube:variables" not in missing_variables
        assert "assets" in missing_variables

        fixture.pause_slow_children()
        barrier = threading.Barrier(4)

        def fetch_slow(url: str) -> tuple[int, bytes]:
            barrier.wait(timeout=5)
            return local_get(url)

        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(fetch_slow, url) for url in fixture.slow_child_urls[:4]]
            try:
                assert fixture.wait_for_slow_children(4, timeout=5), (
                    "four slow child requests did not reach the blocking gate"
                )
                assert fixture.slow_children_active == 4
                assert fixture.max_slow_children_active == 4
                assert all(not future.done() for future in futures), "blocked responses completed early"
            finally:
                fixture.release_slow_children()
            results = [future.result(timeout=5) for future in futures]
        assert all(status == 200 and json.loads(body)["type"] == "Collection" for status, body in results)
        assert fixture.slow_children_active == 0
        assert fixture.max_slow_children_active == 4
        assert fixture.request_count("/catalog-a/meta/slow/") == 4

        recorded_requests = fixture.request_log
        assert recorded_requests
        assert all(
            ipaddress.ip_address(request.client_ip).is_loopback
            for request in recorded_requests
        ), "fixture received a request from a non-loopback client"
        assert fixture.request_count(CATALOG_ROOT_FAILURE_PATH) == 1
        assert fixture.request_count(CATALOG_PARTIAL_FAILURE_PATH) == 1
        assert fixture.request_count("/catalog-partial-failure/meta/candidate.json") == 1
        assert fixture.request_count(PARTIAL_FAILED_CHILD_PATH) == 1

    print("catalog fixture self-check passed (local loopback only)")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="run the deterministic fixture and loopback server self-check",
    )
    arguments = parser.parse_args()
    if not arguments.check:
        parser.error("use --check to run the local self-check")
    _self_check()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
