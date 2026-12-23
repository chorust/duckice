"""Native Icechunk v2 multi-variable forecast fixture for 002 tests.

Generates a non-inline repository containing:
- Shared 4-D coordinates: descending latitude, seam-spanning longitude
  ([-180.0, -179.0, 0.0, 1.0, 178.0, 179.5]), 2 init times, 8 lead times.
- temperature_2m: float32, chunks=(1,4,3,3), sharded, NaN fill at [0,0,2,2] and [0,1,0,0].
- wind_u_10m: float32, chunks=(1,4,3,3), sharded, NaN fill at [0,1,2,2].
- wind_v_10m: float32, chunks=(1,4,3,3), sharded, finite _FillValue=-9999.0 at [0,2,2,2].
- pressure_msl: float32, chunks=(1,2,5,2), plain (heterogeneous chunk shape).
- bad_5d: float32, 5-D array with an extra `level` axis.
"""

from __future__ import annotations

import asyncio
import json
import math
from pathlib import Path
from typing import Any

INIT_TIMES = (1735689600, 1735693200)
LEAD_TIMES = tuple(range(0, 12601, 1800))
LATITUDES = (2.0, 1.0, 0.0, -1.0, -2.0)
LONGITUDES = (-180.0, -179.0, 0.0, 1.0, 178.0, 179.5)
SHAPE = (2, 8, 5, 6)
CHUNKS = (1, 4, 3, 3)
PRESSURE_CHUNKS = (1, 2, 5, 2)


def _libraries():
    import icechunk
    import numpy as np
    import zarr
    from zarr.codecs import BloscCodec

    return icechunk, zarr, np, BloscCodec


def _new_repository(path, icechunk, zarr):
    path.mkdir(parents=True, exist_ok=True)
    config = icechunk.RepositoryConfig.default()
    config.inline_chunk_threshold_bytes = 0
    storage = icechunk.local_filesystem_storage(str(path))
    repo = icechunk.Repository.create(storage, config=config, spec_version=icechunk.SpecVersion.v2)
    session = repo.writable_session(branch="main")
    return storage, session, zarr.open_group(store=session.store, mode="a")


def _write_coordinates(group, np, codec, init_times, lead_times, latitudes, longitudes, spatial=("latitude", "longitude")):
    for name, values, units, calendar in (
        ("init_time", np.asarray(init_times, dtype="int64"), "seconds since 1970-01-01", "proleptic_gregorian"),
        ("lead_time", np.asarray(lead_times, dtype="float64"), "seconds", None),
        (spatial[0], np.asarray(latitudes, dtype="float64"), "degree_north", None),
        (spatial[1], np.asarray(longitudes, dtype="float64"), "degree_east", None),
    ):
        attrs = {"units": units}
        if calendar is not None:
            attrs["calendar"] = calendar
        arr = group.create_array(
            name,
            shape=values.shape,
            dtype=values.dtype,
            chunks=values.shape,
            compressors=codec,
            attributes=attrs,
            dimension_names=(name,),
        )
        arr[:] = values


def _chunk_keys(storage) -> set[str]:
    return {
        k if k.startswith("chunks/") else f"chunks/{k.rsplit('/', 1)[-1]}"
        for k, _ in storage.list_objects(prefix="chunks")
    }


def build_statistic_repository(path: Path, *, case: str = "standard") -> tuple[str, set[str]]:
    """WN3 layer layout, with reordered labels so a hardcoded index gives wrong values."""
    icechunk, zarr, np, BloscCodec = _libraries()
    storage, session, group = _new_repository(path, icechunk, zarr)
    b8 = [BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", typesize=8)]
    longitudes = [0, 1, 179, 180, 250, 359]
    if case == "descending":
        longitudes.reverse()
    missing_coordinate = case == "missing_statistic"
    lead_count = 48 if case == "stream_48" else 2
    leads = [3600 * (i + 1) for i in range(lead_count)]
    _write_coordinates(group, np, b8, INIT_TIMES[:1], leads, [-1, 0, 1],
                       longitudes, spatial=("y", "x"))
    zstd = [zarr.codecs.ZstdCodec(level=0, checksum=False)]
    label_count = 1 if missing_coordinate else 3
    labels = group.create_array("statistic", shape=(label_count,), chunks=(2,), dtype="str",
                                dimension_names=("statistic",), attributes={"units": "1"}, compressors=zstd,
                                fill_value="mean" if missing_coordinate else "")
    if not missing_coordinate:
        labels[:] = np.asarray(["p90", "mean", "p10"])
    coordinates = _chunk_keys(storage)
    shape = (1, label_count, lead_count, 3, 6)
    values = np.arange(math.prod(shape), dtype="float32").reshape(shape)
    values[0, 0, 1, 1, 4] = np.nan
    if case == "descending":
        values = values[..., ::-1]
    for name, filters, units in (
        ("wind_speed_100m", [], "m s-1"),
        ("temperature_2m", [zarr.codecs.ScaleOffset(scale=2, offset=-10)], "degree_Celsius"),
    ):
        array = group.create_array(name, shape=shape, chunks=(1, 1, 1, 3, 6), dtype="float32",
                                   dimension_names=("init_time", "statistic", "lead_time", "y", "x"),
                                   filters=filters, compressors=zstd, fill_value=math.nan, attributes={"units": units})
        array[:] = values
        if case == "oversized_layer" and name == "temperature_2m":
            oversized = zarr.core.buffer.default_buffer_prototype().buffer.from_bytes(bytes(8192))
            asyncio.run(group.store.set(f"{name}/c/0/1/1/0/0", oversized))
    return session.commit("statistical forecast layers"), _chunk_keys(storage) - coordinates


def build_budget_repository(path: Path) -> tuple[str, list[str], set[str]]:
    """A sparse 64-variable grid with bounded on-disk data and large query results."""
    icechunk, zarr, np, BloscCodec = _libraries()
    storage, session, group = _new_repository(path, icechunk, zarr)
    axis = range(-64, 64)
    codec8 = [BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", typesize=8)]
    codec4 = [BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", typesize=4)]
    _write_coordinates(group, np, codec8, INIT_TIMES[:1], range(0, 512 * 3600, 3600), axis, axis)
    coordinates = _chunk_keys(storage)
    names = [f"v{i:02d}" for i in range(64)]
    first_chunk = np.ones((128, 128), dtype=np.float32)
    for name in names:
        array = group.create_array(
            name, shape=(1, 512, 128, 128), dtype="float32", chunks=(1, 1, 128, 128),
            compressors=codec4, fill_value=math.nan,
            dimension_names=("init_time", "lead_time", "latitude", "longitude"),
        )
        # Keep an actual data object for the first selected block of each variable.
        array[0, 0, :, :] = first_chunk
    snapshot = session.commit("002 budget fixture")
    return snapshot, names, _chunk_keys(storage) - coordinates


def build_multivar_repository(path: str | Path) -> dict[str, Any]:
    icechunk, zarr, np, BloscCodec = _libraries()
    output = Path(path)
    repo_path = output / "repository"
    storage, session, group = _new_repository(repo_path, icechunk, zarr)
    codec8 = [BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", typesize=8)]
    codec4 = [BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", typesize=4)]
    _write_coordinates(group, np, codec8, INIT_TIMES, LEAD_TIMES, LATITUDES, LONGITUDES)

    object_categories: dict[str, str] = {}
    seen = set()

    def track(category: str) -> None:
        current = _chunk_keys(storage)
        for key in current - seen:
            object_categories[key] = category
        seen.update(current)

    track("coordinate_chunk")

    base = np.arange(math.prod(SHAPE), dtype="float32").reshape(SHAPE)

    t2m = base.copy()
    t2m[0, 0, 2, 2] = np.nan
    t2m[0, 1, 0, 0] = np.nan
    t2m[0, 3, 2, 2] = np.nan
    t2m_arr = group.create_array(
        "temperature_2m",
        shape=SHAPE,
        dtype="float32",
        shards={"shape": CHUNKS, "index_location": "end"},
        chunks=CHUNKS,
        compressors=codec4,
        fill_value=math.nan,
        attributes={"units": "degree_Celsius"},
        dimension_names=("init_time", "lead_time", "latitude", "longitude"),
    )
    t2m_arr[:] = t2m
    track("var:temperature_2m")

    u10 = base.copy() + np.float32(500.0)
    u10[0, 1, 2, 2] = np.nan
    u10[0, 3, 2, 2] = np.nan
    u10_arr = group.create_array(
        "wind_u_10m",
        shape=SHAPE,
        dtype="float32",
        shards={"shape": CHUNKS, "index_location": "end"},
        chunks=CHUNKS,
        compressors=codec4,
        fill_value=math.nan,
        attributes={"units": "m s-1"},
        dimension_names=("init_time", "lead_time", "latitude", "longitude"),
    )
    u10_arr[:] = u10
    track("var:wind_u_10m")

    v10 = base.copy() + np.float32(1000.0)
    v10[0, 2, 2, 2] = np.float32(-9999.0)
    v10[0, 3, 2, 2] = np.float32(-9999.0)
    v10_arr = group.create_array(
        "wind_v_10m",
        shape=SHAPE,
        dtype="float32",
        shards={"shape": CHUNKS, "index_location": "end"},
        chunks=CHUNKS,
        compressors=codec4,
        fill_value=np.float32(-9999.0),
        attributes={"units": "m s-1", "_FillValue": -9999.0},
        dimension_names=("init_time", "lead_time", "latitude", "longitude"),
    )
    v10_arr[:] = v10
    track("var:wind_v_10m")

    pmsl = base.copy() + np.float32(100000.0)
    pmsl[0, 3, 2, 2] = np.nan
    pmsl_arr = group.create_array(
        "pressure_msl",
        shape=SHAPE,
        dtype="float32",
        chunks=PRESSURE_CHUNKS,
        compressors=codec4,
        fill_value=math.nan,
        attributes={"units": "Pa"},
        dimension_names=("init_time", "lead_time", "latitude", "longitude"),
    )
    pmsl_arr[:] = pmsl
    track("var:pressure_msl")

    statistic = group.create_array(
        "statistic", shape=SHAPE, dtype="float32", chunks=CHUNKS, compressors=codec4,
        fill_value=math.nan, dimension_names=("init_time", "lead_time", "latitude", "longitude"),
    )
    statistic[0, 0, 2, 2] = 42.0
    track("var:statistic")

    bad_5d = np.zeros((2, 8, 2, 5, 6), dtype="float32")
    bad_arr = group.create_array(
        "bad_5d",
        shape=bad_5d.shape,
        dtype="float32",
        chunks=(1, 4, 1, 3, 3),
        compressors=codec4,
        fill_value=math.nan,
        attributes={"units": "1"},
        dimension_names=("init_time", "lead_time", "level", "latitude", "longitude"),
    )
    bad_arr[:] = bad_5d
    track("var:bad_5d")

    snapshot_id = session.commit("002 multi-variable fixture")
    manifest = {
        "repository": str(repo_path.relative_to(output)),
        "snapshot_id": snapshot_id,
        "coordinates": {
            "init_time": list(INIT_TIMES),
            "lead_time": list(LEAD_TIMES),
            "latitude": list(LATITUDES),
            "longitude": list(LONGITUDES),
        },
        "shape": list(SHAPE),
        "chunks": list(CHUNKS),
        "pressure_chunks": list(PRESSURE_CHUNKS),
        "object_categories": object_categories,
    }
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest
