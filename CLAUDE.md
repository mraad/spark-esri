# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

A Python package (`spark_esri`) that lets Apache Spark run inside a Jupyter notebook embedded in ArcGIS Pro, by launching Spark against the JVM/Java runtime bundled with Pro instead of a standalone Spark install. The rest of the repo is a collection of Jupyter notebooks that demonstrate spatial analytics on top of it (spatial binning, H3 hexbin aggregation, micro-pathing, virtual gate crossings, taxi-trip-duration ML, remote execution on Databricks, etc.), plus an ArcGIS Python Toolbox for Parquet import/export.

This is **not** a typical app repo — there is no linter or CI config. Development happens interactively inside ArcGIS Pro's bundled Jupyter environment (or Jupyter Lab for the Databricks-connect notebooks). There is a headless smoke-test suite under `tests/` (see below) covering the six notebooks that need neither a live Pro map nor external data, plus the whole `insert_cursor` package; everything else is still validated by running the notebook by hand.

## Runtime environment constraints

- Windows-only, and only functional **inside ArcGIS Pro's Python environment** — `python/spark_esri` imports `arcpy` and `winreg` at module load time, so it cannot be imported or exercised outside Pro (plain CPython on another OS fails at import).
- `spark_start()` (in `python/spark_esri/__init__.py`) locates Pro's install dir via `arcpy.GetInstallInfo()`, points `JAVA_HOME`/`HADOOP_HOME`/`SPARK_HOME` at Pro's bundled `Java/runtime` folder, resolves the active conda env's `python.exe` for `PYSPARK_PYTHON`, and manually launches/tears down the py4j gateway (stock `pyspark.java_gateway.launch_gateway`, passing `popen_kwargs` to suppress stdout/stderr — required or the JVM dies immediately inside Pro) so the JVM subprocess can be explicitly killed on `spark_stop()` via Windows `taskkill /f /t`, since Pro's embedded JVM won't die from `spark.stop()` alone.
- **`SPARK_HOME` overrides Pro's bundled Spark**, and `_bootstrap_sys_path` supports three layouts: Pro's bundled zips, a pip-installed pyspark, and a downloaded Spark distro. The discriminator is **whether `pyspark` is already importable** — *not* the presence of `python/lib/*.zip`, because a pip-installed pyspark ships those zips too. If pyspark imports, `sys.path` is deliberately left untouched rather than shadowed with a zip from a different Spark home.
- **Pro 3.7.x (verified through 3.7.2) bundles Spark 4.1.1, which cannot run any executor-side Python** on Windows + Python 3.12+ (upstream SPARK-53759, Esri KB 000039267; fixed in 3.5.9 / 4.0.3 / 4.1.2). `@udf`, `@pandas_udf` and `rdd.map()` all die with `Python worker exited unexpectedly (crashed)` / `WinError 10038`. Driver-side SQL, DataFrames, `toPandas()` and `toLocalIterator()` are unaffected — which is why the map-drawing notebooks still work on the bundled Spark. Remedy is `pip install "pyspark>=4.1.2"` + `SPARK_HOME`. **Pro 3.8.x (verified 3.8.1) bundles Spark `4.2.0-esri-1` on JDK 21, which carries the fix** — UDFs work on the bundled Spark, no pip pyspark needed. Its jar is unversioned (`spark-core_2.13.jar`), so `_spark_home_version()` returns `None` there. `check_python_worker_support()` warns on the affected combination; `_needs_spark53759_fix()` is branch-aware, so don't "simplify" it to a flat `< 4.1.2`.
- **A UDF whose input takes over 15 s looks like SPARK-53759.** In the simple-worker path (Windows, or `spark.python.use.daemon=false`), `local_connect_and_auth` does `sock.settimeout(SPARK_AUTH_SOCKET_TIMEOUT)` (from `spark.python.authenticate.socketTimeout`, 15 s) and never clears it, so the worker dies while it waits for rows: `Python worker exited unexpectedly (crashed)`. Reproduced on 3.5.10, 4.1.3, 4.2.1 and 4.3.0 with one partition and a 20 s input. Small data hits it too: `createDataFrame(list)` needs its own worker, simple workers start one after the other (over 1 s each), so on 8-12 cores a UDF on it waited too long. `spark_start` sets `1d` since 0.15; raising it to a shorter value only moves the crash.
- **Spark 4 defaults ANSI SQL on; `spark_start` turns it back off** via `SPARK3_SQL_COMPAT` so the pre-ANSI notebooks keep working (`1/0` → null, lenient casts). User config is applied *after* it, so callers can re-enable.
- Because of the manual gateway lifecycle, always pair `spark_start()` with `spark_stop()` — leftover `PYSPARK_GATEWAY_PORT`/`PYSPARK_GATEWAY_SECRET` env vars or JVM subprocesses from a prior run will cause the next `spark_start()` to misbehave (both functions clear them). Note `spark_stop()` must not call `SparkSession.builder.getOrCreate()`: on Spark 4 that *creates* a new (possibly Spark Connect) session when none is active.
- A `@pandas_udf("double")` — DDL **string** return type — is parsed through the JVM, so it can only be declared once a session exists. `@pandas_udf(DoubleType())` takes a Python object and has no such ordering constraint. This bites when porting notebook cells to scripts, where the session isn't pre-injected.

## Package layout

- `python/spark_esri/__init__.py` — main entry point: `spark_start(config: Dict={}, probe_udf: bool=False)` / `spark_stop()`. This is what notebooks import (`from spark_esri import spark_start, spark_stop`). `probe_udf=True` actually runs one executor-side task to turn the version heuristic into a fact.
- `python/spark_dbconnect` was **removed in 0.14**: it targeted `databricks-connect==6.6` on Python 3.6, which cannot be installed on Pro 3.7/3.8 (Python 3.13). The three `spark_dbconnect*.ipynb` notebooks remain as historical records (a markdown cell at the top says so).
- `python/insert_cursor/__init__.py` — helpers to materialize a Spark `DataFrame` into an in-memory (or on-disk) ArcGIS feature class via `arcpy.da.InsertCursor`, so Spark query results can be visualized on a Pro map. Key entry points: `insert_df` (WKB/WKT shape column), `insert_df_xy` (separate x/y columns → points), `insert_df_hex` (H3-style hex index column, requires the optional [`gridhex`](https://github.com/mraad/grid-hex) package), and `insert_df_progress` (same as `insert_df` but drives Pro's progress bar and supports cancellation). All of these assume the DataFrame's leading column(s) are the geometry — trailing columns become feature class attributes via `_df_to_fields`, which maps Spark types to Esri field types (`IntegerType`/`LongType`→`LONG`, `Float`/`Double`/`Decimal`→`DOUBLE`, `Date`/`Timestamp`→`DATE`, everything else→`STRING`).
- `tools/ParquetToolbox.pyt` — an ArcGIS Python Toolbox (loaded directly into Pro, not via pip) with `ExportTool`/`ImportTool` for converting feature classes to/from Parquet on local disk or S3/GCS (via optional `boto3`/`s3fs`/`gcsfs`).
- `*.ipynb` at the repo root — worked examples; each is effectively a "how to use this feature" doc. Notably `spark_esri.ipynb` (spatial binning), `H3*.ipynb` (H3 hex aggregation variants: broadcast join, local iterator, pandas UDF), `micro_path.ipynb`, `virtual_gates.ipynb`, `taxi_trips_duration_*.ipynb` (ML pipeline), `spark_dbconnect*.ipynb` (remote Databricks execution).

## Build / install

There is no build step beyond standard `setuptools` packaging (`pyproject.toml` declares `setuptools.build_meta`; package metadata lives in `setup.py` only — `setup.cfg` was deleted in 0.14). The version is in two places that must agree: `setup.py` and `__version__` in `python/spark_esri/__init__.py`.

```commandline
# Install into the active (ArcGIS Pro) conda env, from repo root:
pip install .

# Build a wheel into dist/ (clears build/ first - a stale build/lib re-adds deleted packages):
sh egg_wheel.sh
```

Packages are discovered under `python/` (`package_dir={"": "python"}`), so new top-level packages must live under `python/<name>/`.

## Environment variables that affect Spark startup

- `SPARK_HOME` — if set, overrides everything else. Read **at import time**, so changing it mid-session requires a kernel restart (`spark_start` warns if it changed). When **unset**, `_auto_spark_home()` prefers an importable pip pyspark (it ships its own `jars/` and `bin/`) over Pro's bundled Spark — its python code is imported regardless, so pairing it with Pro's jars would be a version mismatch. A `SPARK_HOME` naming a folder that **doesn't exist** (a `setx`-pinned path to a deleted/renamed env) warns and falls back on auto-detection; an existing non-Spark folder still raises.
- `PYSPARK_PYTHON` — must point at the active conda env's `python.exe`. `spark_start` auto-detects via `CONDA_PREFIX` → `CONDA_DEFAULT_ENV` (only if absolute — it usually holds just the env *name*) → `sys.prefix` → legacy `proenv.txt` → registry `HKCU\SOFTWARE\ESRI\ArcGISPro\PythonCondaEnv` → `arcgispro-py3` with a warning. An already-set value is respected.
- `HADOOP_HOME` — auto-set to Pro's bundled `Java/runtime/hadoop` unless already present in the environment.
- `PYSPARK_GATEWAY_PORT` / `PYSPARK_GATEWAY_SECRET` — must NOT be left over from a previous session; `spark_start` deletes them defensively.
- `SPARK_ESRI_NO_WARN=1` silences the SPARK-53759 warning; `SPARK_ESRI_STRICT=1` raises instead of warning (for CI).
- `SPARK_ESRI_TEST_ROWS` — row count for the `tests/` suite (default 50000).

## Tests

```commandline
python tests\run_all.py            # or: python tests\run_all.py t_qr
```

Run with the active env's own interpreter (`%LOCALAPPDATA%\ESRI\conda\envs\spark_esri\python.exe`, or Pro's `bin\Python\envs\arcgispro-py3\python.exe`); no per-invocation setup is needed. `run_all.py` echoes `SPARK_HOME` on its first line, and `t_spark_version` reports the resolved home — on Pro 3.7 (bundled Spark 4.1.1), if that shows Pro's bundled Spark, every UDF test will fail with SPARK-53759. On Pro 3.8 the bundled Spark is fine.

Plain scripts, no Jupyter. `run_all.py` runs each `t_*.py` in its own subprocess (a Spark session is a process-global singleton that can't be cleanly rebuilt in-process) and reports PASS / SKIP / FAIL, exiting non-zero only on FAIL. Exit code `77` means SKIP — used when an optional dep is missing. With `numba`, `h3` and `gridhex` installed (gridhex via `pip install "gridhex @ git+https://github.com/mraad/grid-hex"` — the package is at the repo root, not `src/main/python`), a clean run is **10 passed / 0 skipped / 0 failed**. In stock `arcgispro-py3` gridhex is missing, so a clean run is **9 passed / 1 skipped**. Both counts assume `NorthSea.gdb` is found; without it `t_northsea` also SKIPs (one more skip).

`t_northsea.py` is the real-data test: it reads `Wellbores`/`Pipelines`/`Discoveries` (EPSG 4230) from the NorthSea project's `NorthSea.gdb` **read-only** (default `%USERPROFILE%\Documents\ArcGIS\Projects\NorthSea\NorthSea.gdb`, override with `SPARK_ESRI_NORTHSEA_GDB`; SKIPs if absent), and checks every Spark result against plain arcpy/python. Key rows on `OBJECTID` — `wellbore_name` is not unique.

**Pre-1970 timestamps on Windows**: pyspark's row path (`collect`/`toLocalIterator`/`createDataFrame` from tuples) uses `datetime.fromtimestamp`/`time.mktime`, which fail for negative epochs on Windows (`OSError [Errno 22]` / `OverflowError`) for both `TimestampType` and `TimestampNTZType`. `insert_cursor._local_rows` works around the read side by shipping `cast(cast(c as timestamp_ntz) as string)` and parsing it in Python; every `insert_df*` must go through it, not `toLocalIterator()`. **Only a plain cast to string is zone-free**: `timestampdiff()` and `date_format()` on a `timestamp_ntz` go through the session zone and shift a wall time inside a DST gap by an hour (1992-05-03 00:00 in America/Bogota, a date two NorthSea wells carry). For the write side, build DataFrames from pandas (Arrow is unaffected) or SQL literals, and use `TimestampNTZType` for geodatabase dates — `TimestampType` cannot hold a DST-gap wall time at all.

**Pass Spark booleans as `'true'`/`'false'` strings.** `SparkConf.set(k, True)` stores `'True'`; the JVM accepts that, but pyspark 4.2 compares some confs to the literal `'true'` (`createDataFrame(pandas)` skips Arrow on `'True'` with no warning). `spark_start` lowercases bools, including user config.

`gridhex` is GitHub-only (not on PyPI). A plain `pip install <clone>` works even when the clone lives on a VM shared drive (e.g. Parallels). Only **`pip install -e`** breaks there: with `--use-pep517` pip rewrites the drive letter to UNC and dies with `WinError 3`, and without it the legacy `setup.py develop` path reports success while leaving an `egg-link` plus an **empty** `easy-install.pth`, so the package stays unimportable. Python imports from such drives fine — only pip's normalization breaks. See the README for the editable-style `.pth` fallback.

The repo is 0.15 (`setup.py` and `__version__` must agree). The five README diagrams (`media/*.svg`, shown at `width="600"`) are plain SVG text with the values inline; `media/test-results.svg` and `media/pro-runtime-layout.svg` hold measured numbers, so edit them after a new test run or Pro upgrade. Note the tests do **not** use it: `_harness` prepends the repo's `python/` to `sys.path`, so `tests/` always exercises the working copy, not the installed one. After changing `python/spark_esri`, reinstall before checking behaviour in a Pro notebook.

`_harness` puts `python/` on `sys.path` **at import time**, not inside `start()`, so every test can `import insert_cursor` / `import spark_esri` at module scope and still run standalone (`python tests\t_insert_cursor.py`), not only via `run_all.py`.

**`arcpy` does not need an open ArcGIS Pro project.** `t_insert_cursor.py` exercises the entire `insert_cursor` package headlessly — `CreateFeatureclass`/`InsertCursor`/`SearchCursor` against the `memory` workspace, and the progressor APIs, all work in standalone arcpy at ArcInfo level. Only `arcpy.mp` and named map layers require a live project. Always open `SearchCursor` under `with`: an unreleased cursor holds a schema lock and makes a later `Delete` fail intermittently.

**`insert_cursor` write rules (0.14).** `_insert_cursor` runs every field name through `arcpy.ValidateFieldName` and writes with the validated name (Spark's `count(1)` becomes `count_1_`). It deletes an existing feature class only in `memory`/`in_memory` or when `arcpy.env.overwriteOutput` is on; otherwise it raises before any row is written. Standalone arcpy defaults `overwriteOutput` to False. `insert_df_progress` returns `None` on a cancel mid-write; `t_insert_cursor` fakes the cancel by swapping the `isCancelled` property on `type(arcpy.env)` and restoring it.

**ParquetToolbox.** `t_parquet_export.py` loads the `.pyt` with `importlib` and calls `ExportTool.execute()` with `SimpleNamespace` stand-ins for the parameters (no Spark, no Pro project). pyarrow 22+ rejects `write_table(version="2.0")`, so the tool writes `"2.6"`; `flavor="spark"` writes Spark's legacy timestamp, so `TimestampOffset` values come back as naive UTC. The Import tool needs `arcpy.mp.ArcGISProject("current")` and is not tested.

`t_spark_version.py` is the one that matters after a Pro or Spark upgrade: it exercises `rdd.map()`, `@udf` and `@pandas_udf`, so it fails loudly if SPARK-53759 regresses, and it unit-tests `_needs_spark53759_fix` against the full affected/fixed version matrix.

## Working with notebooks

The `tests/` suite covers the six notebooks needing neither a live map nor external data, plus `insert_cursor` directly. For everything else, verifying a change still means running the notebook end-to-end inside ArcGIS Pro and confirming features render on the map — 13 notebooks need a live layer (`Broadcast`, `Gates`, `Slicks39N`, `Predictions`), and 8 need a remote cluster, the proprietary `sparkgeo`/`esri_spark` jars, MinIO, a GPU, or IPython magics. Note the blocker there is reading a *named map layer*, not `insert_cursor` itself — writing the results back out is covered by `t_insert_cursor.py`.

Several notebooks carry pre-existing latent bugs that are *not* Spark-4 related and remain unfixed: missing `import math` / `import arcpy`, an undefined bare `sql()` in the cells written for a Zeppelin-style pre-injected environment, and `SparkJoinOnGPU.ipynb` joining a view `v2` that is never created. `H3.ipynb` / `SparkGeo*.ipynb` / `sparkgeo_in_pro.ipynb` also pin `sparkgeo` jars built for Spark 3.0–3.5, which are binary-incompatible with Spark 4.
