# GeoParquet Inventory

GeoParquet Inventory is a command-line tool for cataloging local Parquet datasets before importing them into a geospatial workflow. Give it a file or folder and it reports row counts, schema names, geometry columns, coordinate reference systems, and declared bounding boxes. Files with unreadable footers or unusable metadata remain visible in the inventory.

## Run the included demo

The commands below assume Linux, Bash, a C++17 compiler, CMake 3.16 or newer, and Python 3.9 or newer. The pipeline uses the C++ and Python standard libraries. The included input files are ready to use.

From this project directory, run:

```bash
cmake -S . -B /tmp/geoparquet-build -DCMAKE_BUILD_TYPE=Release
cmake --build /tmp/geoparquet-build
python3 -B inventory.py examples/demo \
  --reader /tmp/geoparquet-build/parquet_footer \
  --out-dir /tmp/geoparquet-demo \
  --workers 4
```

The demo finds **5 files** with **2 GeoParquet, 1 plain Parquet, 1 invalid geo entry, and 1 unreadable file**. The four readable fixtures were written with DuckDB using synthetic data. The broken fixture is a truncated copy.

| Demo file | Expected result |
| --- | --- |
| `north/city_points.parquet` | Three WKB points, declared box, default `OGC:CRS84` |
| `south/site_centroids.parquet` | Two geometry columns, unknown CRS for the primary column, explicit CRS for the secondary column |
| `lookup.parquet` | Regular Parquet with no `geo` key |
| `south/bad_geo.parquet` | Readable footer with malformed GeoParquet JSON |
| `broken.parquet` | Truncated file with a missing Parquet trailer |

`/tmp/geoparquet-demo/inventory.csv` is a spreadsheet-friendly file list with one row per input and fields for its primary geometry. `/tmp/geoparquet-demo/inventory.json` includes summary counts, the Parquet root schema, writer information when available, and the selected fields for every geometry column.

Substitute your own local file or folder for `examples/demo`. The scanner walks subdirectories and accepts `.parquet` and `.geoparquet` case-insensitively. It can also inventory a single file using the same command. Use different output folders for simultaneous runs.

## What happens in a scan

1. **Discover.** Python finds and sorts the inputs. A bounded thread pool manages up to `--workers` C++ subprocesses at a time.
2. **Extract.** The C++ worker locates the footer and decodes selected fields using the Thrift Compact Protocol. It returns metadata for one file without decoding any data pages.
3. **Interpret.** Python parses the footer's `geo` JSON, checks declared geometry names against the root schema, and applies GeoParquet metadata rules. An omitted CRS defaults to `OGC:CRS84`. An explicit `null` means the CRS is unknown.
4. **Report.** Python writes JSON and CSV in input path order. Each file gets its own result even when other inputs fail.

| Status | Meaning |
| --- | --- |
| `geoparquet` | The supported `geo` metadata passed the inventory's checks. |
| `plain_parquet` | The footer is readable and the `geo` key is absent. |
| `invalid_geo` | The `geo` entry failed decoding or a metadata check. |
| `unsupported_geo` | The `geo` entry declares a version outside the supported set. |
| `read_error` | The worker could not extract the footer, timed out, or produced unreadable output. |

By default a completed report returns exit code 0. Add `--strict` to return 1 when any file is invalid, unsupported, or unreadable. Both reports are still written. Invalid command arguments, discovery errors, or report write errors return 2.

## Source files

| File | Role |
| --- | --- |
| `CMakeLists.txt` | Builds the `parquet_footer` executable. |
| `src/footer_reader.cpp` | Locates the footer, maps Parquet field IDs, and emits one worker response. |
| `src/compact_reader.hpp` | Reads Compact Protocol fields from a bounded byte buffer. |
| `inventory.py` | Runs the CLI, discovers inputs, schedules workers, and writes reports. |
| `geo_metadata.py` | Checks and normalizes the selected geospatial fields. |
| `examples/demo/` | Contains the five inputs for the demo. |

## Scope

The inventory interprets `geo` metadata for GeoParquet 1.0.0 and 1.1.0. It reports what each footer declares. Checking geometry coordinates, verifying a declared bounding box against actual data, validating the full PROJJSON schema, and handling native-only geometry schemas are outside its scope. The worker supports unencrypted local Parquet files with footers up to 32 MiB and has a 15-second timeout per file. Each report is replaced after staging its complete contents.

- [Apache Parquet file layout](https://parquet.apache.org/docs/file-format/)
- [Apache Thrift Compact Protocol](https://github.com/apache/thrift/blob/master/doc/specs/thrift-compact-protocol.md)
- [GeoParquet 1.0.0 specification](https://geoparquet.org/releases/v1.0.0/)
- [GeoParquet 1.1.0 specification](https://geoparquet.org/releases/v1.1.0/)
