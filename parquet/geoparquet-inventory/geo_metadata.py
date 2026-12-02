"""Interpret the GeoParquet metadata carried in a Parquet footer."""

import json
import math

NATIVE_ENCODINGS = {
    "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon",
}
GEOMETRY_TYPES = {
    "Point", "LineString", "Polygon", "MultiPoint", "MultiLineString",
    "MultiPolygon", "GeometryCollection",
}
GEOMETRY_TYPES |= {name + " Z" for name in GEOMETRY_TYPES}
SUPPORTED_VERSIONS = {"1.0.0", "1.1.0"}


class InvalidGeo(ValueError):
    """The geo entry is missing a value or fails a metadata check."""


class UnsupportedGeo(ValueError):
    """The geo entry names a version outside the inventory's support."""


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise InvalidGeo(f"Duplicate JSON key {key!r}")
        result[key] = value
    return result


def _finite_float(text):
    value = float(text)
    if not math.isfinite(value):
        raise InvalidGeo("geo JSON contains a non-finite number")
    return value


def _read_column(name, column, allowed_encodings):
    if not isinstance(column, dict):
        raise InvalidGeo(f"{name!r} column metadata must be an object")

    encoding = column.get("encoding")
    if not isinstance(encoding, str) or encoding not in allowed_encodings:
        raise InvalidGeo(f"{name!r} has a missing or invalid encoding")
    types = column.get("geometry_types")
    if not isinstance(types, list) or any(
        not isinstance(item, str) or item not in GEOMETRY_TYPES for item in types
    ):
        raise InvalidGeo(f"{name!r} must declare a geometry_types array of known types")
    if len(types) != len(set(types)):
        raise InvalidGeo(f"{name!r} repeats a geometry type")

    bbox = column.get("bbox")
    if "bbox" in column and (
        not isinstance(bbox, list) or len(bbox) not in (4, 6)
        or any(type(value) not in (int, float) for value in bbox)
    ):
        raise InvalidGeo(f"{name!r} bbox must contain four or six numbers")

    if "crs" not in column:
        crs_mode, crs = "default", "OGC:CRS84"
    elif column["crs"] is None:
        crs_mode, crs = "unknown", None
    elif isinstance(column["crs"], dict):
        crs_mode, crs = "explicit", column["crs"]
    else:
        raise InvalidGeo(f"{name!r} crs must be an object or null")

    return {
        "encoding": encoding,
        "geometry_types": types,
        "bbox": bbox,
        "crs_mode": crs_mode,
        "crs": crs,
    }


def parse_geo(raw_geo, root_columns):
    """Return selected, checked fields for all declared geometry columns."""
    if raw_geo is None:
        raise InvalidGeo("The geo key has no value")
    try:
        geo = json.loads(
            raw_geo.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_finite_float,
            parse_float=_finite_float,
        )
    except InvalidGeo:
        raise
    except (ValueError, RecursionError) as exc:
        raise InvalidGeo(f"Cannot decode geo JSON ({exc})") from exc
    if not isinstance(geo, dict):
        raise InvalidGeo("The geo value must be a JSON object")

    version = geo.get("version")
    if not isinstance(version, str) or not version.strip():
        raise InvalidGeo("Missing GeoParquet version")
    if version not in SUPPORTED_VERSIONS:
        raise UnsupportedGeo(f"GeoParquet version {version!r} is outside 1.0.0 and 1.1.0")

    primary = geo.get("primary_column")
    columns = geo.get("columns")
    if not isinstance(primary, str) or not primary or not isinstance(columns, dict):
        raise InvalidGeo("Expected a primary_column name and a columns object")
    if primary not in columns:
        raise InvalidGeo(f"Primary geometry {primary!r} has no column metadata")

    root_names = set(root_columns)
    allowed_encodings = {"WKB"}
    if version == "1.1.0":
        allowed_encodings.update(NATIVE_ENCODINGS)
    checked_columns = {}
    for name, column in columns.items():
        if not name or name not in root_names:
            raise InvalidGeo(f"Geometry column {name!r} is absent from the root Parquet schema")
        checked_columns[name] = _read_column(name, column, allowed_encodings)
    return {"version": version, "primary_column": primary, "columns": checked_columns}
