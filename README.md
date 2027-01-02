# Spark Esri

Spark Esri runs [Apache Spark](https://spark.apache.org/) in a
[Jupyter notebook in ArcGIS Pro](https://pro.arcgis.com/en/pro-app/arcpy/get-started/pro-notebooks.htm).
It uses the Java runtime and the Spark that ship with ArcGIS Pro. You do not install Java.
You do not install a separate Spark cluster.

The repository has three parts:

- **`spark_esri`**: a Python package. It starts and stops a local Spark session in ArcGIS Pro.
- **`insert_cursor`**: a Python package. It writes a Spark DataFrame to an ArcGIS feature
  class, so you can show the result on a map.
- **Notebooks**: worked examples of spatial analysis with Spark. Examples are spatial binning,
  H3 hexagons, micro-paths, virtual gate crossings and taxi trip durations.

The repository also has an ArcGIS Python toolbox, `tools/ParquetToolbox.pyt`. It exports a
feature class to Parquet and imports Parquet to a feature class.

Current version: **0.15** (Dec 31, 2026).

Start with [Spatial Binning](spark_esri.ipynb). Run the notebook to see how many AIS positions fall in each grid cell near the Port of Miami.

## Contents

- [Compatibility](#compatibility)
- [How it works](#how-it-works)
- [Installation](#installation)
- [Usage](#usage)
- [Known issues](#known-issues)
- [Tests](#tests)
- [Notebooks](#notebooks)
- [Change log](#change-log)
- [TODO](#todo)
- [References](#references)

## Compatibility

| ArcGIS Pro | Bundled Spark | Java (bundled) | Python | Python UDFs on bundled Spark | Action |
|---|---|---|---|---|---|
| **3.8.x** (tested 3.8.1) | 4.2.0-esri-1 | Temurin 21.0.12.1 | 3.13 | Yes | None. Use the bundled Spark. |
| **3.7.x** (tested 3.7.1, 3.7.2, 3.7.4) | 4.1.1-esri-1 | Temurin 17.0.18 | 3.13 | **No** (SPARK-53759) | Install `pyspark>=4.1.2`. |
| 2.6 to 3.6 | Not recorded | Not recorded | Not recorded | Not tested with 0.14 | Use an older release of this project. |

"Python UDFs" means executor-side Python: `rdd.map()`, `@udf` and `@pandas_udf`.
Spark SQL, DataFrames, `toPandas()` and `toLocalIterator()` work on Pro 3.7 and Pro 3.8.
The Java versions were read on Pro 3.7.4 and Pro 3.8.1.

> **Note:** Version 0.14 has three fixes for Spark 4.2. Use 0.14 or later on ArcGIS Pro 3.8.
> Version 0.13 starts on Pro 3.8, but it shows a false warning, and it can fail on dates
> before 1970. See [Known issues](#known-issues).

## How it works

### Spark selection

`spark_esri` selects a Spark when you import it. It does not change the selection after the
import. To use a different Spark, restart the notebook kernel.

<img src="media/spark-home-resolution.svg" width="600" alt="Decision flow that spark_esri uses to select a Spark home">

The rules are:

1. If `SPARK_HOME` is set and the folder exists, `spark_esri` uses it.
2. If `SPARK_HOME` is set and the folder does not exist, `spark_esri` shows a warning. Then it
   continues with rule 3.
3. If `SPARK_HOME` is not set and `pyspark` is installed in the active conda environment,
   `spark_esri` uses that `pyspark`. A pip `pyspark` has its own `jars\` folder.
4. If no other rule applies, `spark_esri` uses the Spark that ships with ArcGIS Pro.

A Spark home must contain `bin\spark-submit.cmd` and a `jars\` folder. If `SPARK_HOME` does
not contain them, `spark_esri` also looks in `<SPARK_HOME>\pyspark` and in
`<SPARK_HOME>\Lib\site-packages\pyspark`. If it cannot find a Spark home, it raises
`RuntimeError`.

If `pyspark` can be imported, `spark_esri` does not change `sys.path`. A `pyspark.zip` from a
different Spark home would cause a version mismatch. `spark_esri` shows a warning if the
imported `pyspark` and `SPARK_HOME` are not the same folder.

### Spark runtime in ArcGIS Pro

ArcGIS Pro keeps its Java runtime and its Spark in
`C:\Program Files\ArcGIS\Pro\Java\runtime\`. The folder layout is the same in Pro 3.7 and
Pro 3.8. The highlighted items changed in Pro 3.8.

<img src="media/pro-runtime-layout.svg" width="600" alt="Folders of the Spark runtime in ArcGIS Pro 3.7.4 and 3.8.1">

In Pro 3.8, the Spark core jar has no version in its name (`spark-core_2.13.jar`).
`spark_esri` reads the version from that name to find a mismatch between `pyspark` and the
jars. If the name has no version, `spark_esri` does not do this check.

### Environment variables

`spark_start()` sets these environment variables before it starts the Java process.

| Variable | Value | Condition |
|---|---|---|
| `SPARK_HOME` | The Spark home from [Spark selection](#spark-selection). | Always. |
| `JAVA_HOME` | `<Pro>\Java\runtime\jre` | Always. |
| `HADOOP_HOME` | `<Pro>\Java\runtime\hadoop`. Its `bin\` folder is added to `PATH`. | Only if `HADOOP_HOME` is not set. |
| `PYSPARK_PYTHON` | The `python.exe` of the active conda environment. | Only if `PYSPARK_PYTHON` is not set. |
| `PYSPARK_GATEWAY_PORT`, `PYSPARK_GATEWAY_SECRET` | Removed. | Always. Old values stop the next start. |

`spark_start()` finds the active conda environment in this sequence:

1. `PYSPARK_PYTHON`, if it is already set.
2. `CONDA_PREFIX`. This is the path of the environment.
3. `CONDA_DEFAULT_ENV`, but only if it is an absolute path. Usually it contains only the name.
4. `sys.prefix`. This is correct in the Python interpreter that runs inside ArcGIS Pro. In
   that interpreter, `sys.executable` is `ArcGISPro.exe`, not `python.exe`.
5. `%LOCALAPPDATA%\ESRI\conda\envs\proenv.txt`. Older Pro versions use this file.
6. The registry value `HKEY_CURRENT_USER\SOFTWARE\ESRI\ArcGISPro\PythonCondaEnv`.
7. `arcgispro-py3`, with a warning.

These variables control `spark_esri` itself:

| Variable | Effect |
|---|---|
| `SPARK_ESRI_NO_WARN=1` | Do not show the SPARK-53759 warning. |
| `SPARK_ESRI_STRICT=1` | Raise an error instead of the SPARK-53759 warning. Use it in automated tests. |
| `SPARK_ESRI_TEST_ROWS` | Number of rows in the test suite. The default is 50000. |
| `SPARK_ESRI_NORTHSEA_GDB` | Path of `NorthSea.gdb` for `t_northsea`. |

### Default Spark settings

`spark_start(config)` applies these settings. Then it applies the settings in `config`.
Your settings replace the defaults.

| Setting | Value | Reason |
|---|---|---|
| `spark.master` | `local[*]` | Use all processor cores of this computer. |
| `spark.driver.host` | `127.0.0.1` | Keep all traffic on this computer. |
| `spark.driver.memory`, `spark.executor.memory` | `32G` | Large local data sets. |
| `spark.ui.enabled`, `spark.ui.showConsoleProgress` | `false` | No web interface and no progress text in a notebook. |
| `spark.sql.execution.arrow.pyspark.enabled` | `true` | Fast data transfer between Spark and pandas. |
| `spark.sql.execution.arrow.pyspark.fallback.enabled` | `true` | Use the slow path if Arrow fails. |
| `spark.sql.catalogImplementation` | `in-memory` | No Hive metastore on disk. |
| `spark.serializer` | `KryoSerializer` | Faster serialization. |
| `spark.python.authenticate.socketTimeout` | `1d` | A UDF can wait for slow input. See [UDF input slower than 15 seconds](#udf-input-slower-than-15-seconds). |
| `spark.sql.ansi.enabled` | `false` | Keep Spark 3 behavior. For example, `1/0` gives null, not an error. |

`spark_start` sends a Python `True` or `False` to Spark as the text `true` or `false`. This
also applies to the values in `config`. See [Boolean settings](#boolean-settings).

### Session lifecycle

`spark_start()` starts the Java process itself, with
`pyspark.java_gateway.launch_gateway`. It hides the output of the Java process. If the output
is not hidden, the Java process stops immediately in ArcGIS Pro.

`spark_stop()` does these steps:

1. It stops the Spark session.
2. It shuts down the gateway.
3. It stops the Java process and all its child processes with `taskkill /f /t`.

ArcGIS Pro does not stop the Java process when you call `spark.stop()`. Thus, always call
`spark_stop()` when you complete your work. Call `spark_stop()` before you call
`spark_start()` again.

## Installation

### Install on ArcGIS Pro 3.8

Pro 3.8 has a Spark that runs Python UDFs. You do not install `pyspark`.

1. Start the **Python Command Prompt** from the ArcGIS Pro program group.

   <img src="media/Command.png" width="320" alt="Python Command Prompt in the Windows start menu">

2. Make the default environment active:

   ```commandline
   proswap arcgispro-py3
   ```

3. Remove an old `spark_esri` environment, if one exists:

   ```commandline
   conda remove --yes --all --name spark_esri
   ```

4. Make a copy of the default environment:

   ```commandline
   conda create --yes --name spark_esri --clone arcgispro-py3
   ```

5. Make the new environment active:

   ```commandline
   proswap spark_esri
   ```

6. Get the source code. This step needs [Git for Windows](https://gitforwindows.org).

   ```commandline
   git clone https://github.com/mraad/spark-esri.git
   ```

7. Go to the source folder:

   ```commandline
   cd spark-esri
   ```

8. Install the package:

   ```commandline
   pip install .
   ```

9. Make sure that the correct version is installed:

   ```commandline
   python -c "import spark_esri; print(spark_esri.__version__)"
   ```

   The result must be `0.14` or later.

10. Restart ArcGIS Pro.

> **Caution:** Do not install packages into `arcgispro-py3`. ArcGIS Pro updates replace that
> environment. Always use a copy.

### Install on ArcGIS Pro 3.7

The Spark in Pro 3.7 cannot run Python UDFs. You must install `pyspark` 4.1.2 or later.

1. Do steps 1 to 5 of [Install on ArcGIS Pro 3.8](#install-on-arcgis-pro-38).
2. Install `pyspark`:

   ```commandline
   pip install "pyspark>=4.1.2"
   ```

3. Do steps 6 to 10 of [Install on ArcGIS Pro 3.8](#install-on-arcgis-pro-38).

Do not set `SPARK_HOME`. `spark_esri` finds the pip `pyspark` and its jars. This continues to
work after `proswap`.

### Optional packages

Install these packages only if you need them.

| Command | Needed by |
|---|---|
| `pip install numba` | `QR`, `SparkPandas` and `MercatorUDF` notebooks. Tests `t_qr`, `t_spark_pandas`, `t_mercator`. |
| `pip install h3` | `H3_*` notebooks. Test `t_h3_pandas_udf`. |
| `pip install "gridhex @ git+https://github.com/mraad/grid-hex"` | `insert_df_hex`. Test `t_insert_df_hex`. |
| `pip install boto3 s3fs` | ParquetToolbox S3 export and import. `minio` notebook. |
| `pip install gcsfs` | ParquetToolbox Google Cloud Storage import. Export writes only to a local disk or S3. |

> **Caution:** Do not pin the old versions that this README recommended before
> (`pandas==1.2`, `pyarrow==1.0.1`, `numba==0.53`, `s3fs==0.4.2`). Spark 4 needs
> `pandas>=2.2.0`, `pyarrow>=15.0.0` and `numpy>=1.22`. Let pip select the versions.

### Proxy settings

If your network has a proxy server, add it to the conda configuration. The configuration file
is `.condarc` in `C:\Program Files\ArcGIS\Pro\bin\Python`.

1. Set the HTTP proxy:

   ```commandline
   conda config --set proxy_servers.http http://username:password@host:port
   ```

2. Set the HTTPS proxy:

   ```commandline
   conda config --set proxy_servers.https https://username:password@host:port
   ```

The result in `.condarc` is similar to this:

```text
ssl_verify: true
proxy_servers:
  http: http://domainname\username:password@host:port
  https: http://domainname\username:password@host:port
```

### Use a different Spark

Use `SPARK_HOME` only to select a Spark that `spark_esri` does not find itself. Examples are a
downloaded Spark distribution or a `pyspark` in a different environment.

- **Downloaded Spark:** extract the archive, for example `spark-4.1.3-bin-hadoop3.tgz`. Use a
  folder path without spaces.
- **pip `pyspark`:** use the `pyspark` folder in `site-packages`.

To set `SPARK_HOME` permanently for the current user:

```commandline
setx SPARK_HOME "%CONDA_PREFIX%\Lib\site-packages\pyspark"
```

To set it only for the current command prompt, use `set` instead of `setx`.

Obey these rules:

- `setx` writes the variable to `HKCU\Environment`. Only processes that start after `setx`
  get the value. Restart ArcGIS Pro. Close and open all command prompts. Restart the notebook
  kernel.
- `setx` expands `%CONDA_PREFIX%` immediately. The value is the path of the environment that
  is active now. If you `proswap` to a different environment, run `setx` again.
- If the folder is removed later, `spark_esri` shows a warning and uses
  [Spark selection](#spark-selection) rules 3 and 4.

## Usage

### Start and stop Spark

```python
from spark_esri import spark_start, spark_stop

spark = spark_start()                    # default settings
spark.sql("select 1 as x").show()
spark_stop()                             # always stop the session
```

To add or replace settings:

```python
spark = spark_start({"spark.sql.shuffle.partitions": 8, "spark.sql.ansi.enabled": True})
```

If a Spark session is already running, `spark_start` returns that session. It does not apply
the new `config` and it does not run the `probe_udf` check. It shows a warning. To change
settings or to run the check, call `spark_stop()` first.

To make sure that Python UDFs work, set `probe_udf=True`. `spark_start` then runs one small
`rdd.map()` task. If the task fails, `spark_start` shows a warning. The probe adds some
seconds to the start.

```python
spark = spark_start(probe_udf=True)
```

### Write a DataFrame to a feature class

The `insert_cursor` functions write to the `memory` workspace by default. The leading column
or columns contain the geometry. All other columns become attributes of the feature class.

| Function | Geometry columns | Notes |
|---|---|---|
| `insert_df(df, name, ws="memory", spatial_reference=3857, shape_type="POLYGON", shape_format="WKB")` | 1 column: WKB or WKT | `shape_type`: `POINT`, `POLYLINE`, `POLYGON`, `MULTIPOINT`. |
| `insert_df_xy(df, name, ws="memory", spatial_reference=3857)` | 2 columns: x, y | Makes points. |
| `insert_df_hex(df, name, size, ws="memory")` | 1 column: hexagon index | Needs `gridhex`. `size` is in meters. |
| `insert_df_progress(df, name, ...)` | Same as `insert_df` | Shows the ArcGIS Pro progress bar. Returns `None` if the user cancels. |

Example:

```python
import insert_cursor as ic

bins = spark.sql("select wkt, n from my_bins")
ic.insert_df(bins, "bins", spatial_reference=4326, shape_format="WKT")
```

Spark types become these Esri field types:

| Spark type | Esri field type |
|---|---|
| `BooleanType`, `ByteType`, `ShortType` | `SHORT` (`true` becomes 1) |
| `IntegerType`, `LongType` | `LONG` |
| `FloatType`, `DoubleType`, `DecimalType` | `DOUBLE` |
| `DateType`, `TimestampType`, `TimestampNTZType` | `DATE` |
| All other types | `STRING` |

**Field names.** `insert_cursor` makes each column name valid for the workspace with
`arcpy.ValidateFieldName`. For example, Spark names an aggregate without an alias `count(1)`.
The field in the feature class is then `count_1_`. To control the name, use an alias in SQL:
`count(1) as n`.

**Existing feature classes.** If a feature class with the same name exists:

- In the `memory` workspace, `insert_cursor` deletes it and writes the new one. Thus, you can
  run a notebook cell again.
- In all other workspaces, `insert_cursor` replaces it only if `arcpy.env.overwriteOutput` is
  `True`. If not, it raises `RuntimeError` before it writes a row, and the old data stays.

**Cancel.** `insert_df_progress` checks the Cancel button of ArcGIS Pro. If the user cancels,
the function deletes the incomplete feature class and returns `None`. If the call replaced an
existing feature class, the old data is gone too.
`insert_df_progress` counts the rows with Spark first, so the query runs two times. It does
not keep all rows in memory.

The `insert_df*` functions do not use `toLocalIterator()` for timestamps. They send each
timestamp as text and convert it in Python. This method has no limit for dates before 1970.
See [Daylight saving gap](#daylight-saving-gap).

- A `TimestampNTZType` value is written as it is. No time zone is used.
- A `TimestampType` value is a moment in time. It is written as the wall time in
  `spark.sql.session.timeZone`, the same as `toPandas()`. For example, 12:00 UTC is written as
  07:00 in an `America/Bogota` session.

### Export and import Parquet

`tools/ParquetToolbox.pyt` is an ArcGIS Python toolbox. To use it, add it to an ArcGIS Pro
project in the **Catalog** pane. It has two tools.

**Export To Parquet** writes a table or feature class to a folder of Parquet files
(`part-00000.parquet`, `part-00001.parquet`, ...). The folder can be on a local disk or in an
S3 bucket. Each file holds up to **Batch Size** rows. The geometry is written as WKB, WKT or
X and Y columns.

- The tool does not write into a local folder that exists and is not empty. Use a new or
  empty folder. Old part files would mix with the new ones. In S3, the folder must not exist.
- The files use Parquet format version 2.6, with the Spark timestamp format.

| Esri field type | Parquet type |
|---|---|
| `OID`, `Integer`, `BigInteger` | `int64` |
| `SmallInteger` | `int16` |
| `Single` | `float32` |
| `Double` | `float64` |
| `Date` | timestamp (seconds) |
| `DateOnly` | `date32` |
| `TimeOnly` | `time64` (microseconds) |
| `TimestampOffset` | timestamp in UTC. The original offset is not kept. |
| `Blob` | `large_binary` |
| All other types | `string` |

**Import From Parquet** reads the `part-*` files of a folder into a feature class or a table.
The folder can be local, in S3 (also MinIO) or in Google Cloud Storage. This tool needs an open
ArcGIS Pro project.

## Known issues

### Python UDFs on Windows (SPARK-53759)

**Applies to:** Spark before 3.5.9, 4.0.3 and 4.1.2, on Windows, with Python 3.12 or later.
This includes the Spark 4.1.1 in ArcGIS Pro 3.7.

**Symptom:** `rdd.map()`, `@udf` and `@pandas_udf` stop with this error:

```text
org.apache.spark.SparkException: Python worker exited unexpectedly (crashed)
OSError: [WinError 10038] An operation was attempted on something that is not a socket
```

**Cause:** an upstream Spark bug,
[SPARK-53759](https://issues.apache.org/jira/browse/SPARK-53759) ("Fix missing flush in the
simple-worker path"). Esri documents it in
[KB 000039267](https://support.esri.com/en-us/knowledge-base/pyspark-crashes-with-python-3-12-on-windows-000039267).
It is not a bug in ArcGIS Pro or in this project. It also occurs in a stock `arcgispro-py3`
environment. No configuration setting prevents it. On Windows, Spark always uses the
simple-worker path, so `spark.python.use.daemon` is already `false` in effect.

**Remedy:**

- On Pro 3.8: no action. Spark 4.2.0 has the fix.
- On Pro 3.7: install `pyspark>=4.1.2`. See [Install on ArcGIS Pro 3.7](#install-on-arcgis-pro-37).

`spark_start()` shows a warning when it finds an affected Spark and Python. The test
`t_spark_version` fails if the bug is present.

### UDF input slower than 15 seconds

**Applies to:** version 0.14 and earlier, on Windows, with all Spark versions that we tested
(3.5.10, 4.1.3, 4.2.0, 4.2.1 and 4.3.0).

**Symptom:** `@udf` or `@pandas_udf` stops with this error, but Spark has the SPARK-53759 fix:

```text
org.apache.spark.SparkException: Python worker exited unexpectedly (crashed)
java.io.IOException: An established connection was aborted by the software in your host machine
```

**Cause:** an upstream Spark bug. On Windows, a Python worker sets a 15-second limit on its
socket before it connects to Spark. It does not remove the limit after it connects. If the input
rows of the UDF arrive after more than 15 seconds, the worker stops.

This also occurs with small data. A DataFrame made from a Python list needs its own workers. Spark
starts the workers one after the other, at more than 1 second each. With 8 or 12 cores, the UDF
waited too long.

**Remedy:** use version 0.15. `spark_start` sets the limit to one day. For version 0.14:

```python
spark = spark_start({"spark.python.authenticate.socketTimeout": "1d"})
```

### Dates before 1970

**Symptom:** on Windows, pyspark fails on dates before 1970:

- `OSError: [Errno 22] Invalid argument`, when Spark sends rows to Python.
- `OverflowError: mktime argument out of range`, when you make a DataFrame from Python rows.

**Cause:** pyspark uses `datetime.fromtimestamp()` and `time.mktime()`. On Windows, these
functions do not accept a time before 1970-01-01.

**Remedy:**

- To write a DataFrame to a feature class, use the `insert_df*` functions. They do not have
  this problem.
- To make a DataFrame, start from a pandas DataFrame or from SQL literals. Do not start from
  a list of Python tuples. The Arrow path does not have this problem.

### Daylight saving gap

**Applies to:** version 0.13, on all ArcGIS Pro versions.

**Symptom:** `insert_df*` wrote some times one hour late.

**Cause:** in a time zone with daylight saving time, one hour does not exist on the day that
the clock moves forward. In America/Bogota, the clock moved from 00:00 to 01:00 on
1992-05-03. Two wells in `NorthSea.gdb` have the date 1992-05-03 00:00. Version 0.13
calculated the time with `timestampdiff()`. Spark calculates `timestampdiff()` in the session
time zone, so it moved 00:00 to 01:00. `date_format()` has the same problem.

<img src="media/dst-gap.svg" width="600" alt="Daylight saving gap in Bogota on 1992-05-03 and how insert_cursor shifted it">

**Remedy:** use version 0.14. It sends each timestamp as `cast(cast(c as timestamp_ntz) as string)`.
A cast to text does not use a time zone.

**Related limit:** a `TimestampType` column cannot hold a time in the gap. Spark keeps a
`TimestampType` as an instant, and that local time has no instant. For geodatabase dates, use
`TimestampNTZType`. A geodatabase date has no time zone, and `TimestampNTZType` keeps the
local date and time without change.

### Boolean settings

**Applies to:** version 0.13 and earlier, with pyspark 4.2 (ArcGIS Pro 3.8).

**Symptom:** `spark.createDataFrame(pandas_df)` did not use Arrow. It was slow, and it failed
on dates before 1970. Spark showed no warning.

**Cause:** `SparkConf.set(key, True)` keeps the text `'True'`. The Java side of Spark accepts
`'True'`. pyspark 4.1 reads the setting from the Java side. pyspark 4.2 compares the text with
`'true'`, and `'True'` is not equal to `'true'`.

<img src="media/arrow-bool.svg" width="600" alt="How a Python True disabled Arrow on pyspark 4.2, and the fix">

**Remedy:** use version 0.14. `spark_start` sends each Python `bool` as `'true'` or `'false'`.
If you set a setting yourself, use the text form:

```python
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")   # correct
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", True)     # can fail on pyspark 4.2
```

### pandas 3 warning

**Applies to:** ArcGIS Pro 3.8.1, which ships pandas 3.0.3.

**Symptom:** pyspark 4.2 shows this warning many times:

```text
FutureWarning: PySpark does not yet fully support pandas >= 3.0.0.
```

**Cause:** pyspark 4.2 shows this warning for all pandas 3 versions.

**Remedy:** none needed. All tests pass with pandas 3.0.3. To hide the warning, add this to
the notebook:

```python
import warnings
warnings.filterwarnings("ignore", message="PySpark does not yet fully support pandas")
```

### Notebooks with old problems

Some notebooks have problems that are not related to Spark 4:

- Some notebooks do not import `math` or `arcpy`.
- Some notebooks call `sql()` without a definition. These cells were written for an
  environment that supplied `sql()`.
- `SparkJoinOnGPU.ipynb` joins a view `v2` that the notebook does not make.
- `H3.ipynb`, `SparkGeo*.ipynb` and `sparkgeo_in_pro.ipynb` use `sparkgeo` jars for
  Spark 3.0 to 3.5. These jars do not work with Spark 4.

## Tests

The tests are in [tests/](tests). They are Python scripts. They do not need Jupyter, and they
do not need an open ArcGIS Pro project. Each test runs in its own process, because a Spark
session cannot start again in the same process.

### Run the tests

1. Start the **Python Command Prompt**.
2. Make your environment active:

   ```commandline
   proswap spark_esri
   ```

3. Go to the source folder:

   ```commandline
   cd spark-esri
   ```

4. Run all tests:

   ```commandline
   python tests\run_all.py
   ```

To run some of the tests, give part of the test name:

```commandline
python tests\run_all.py t_qr
```

`run_all.py` shows `PASS`, `SKIP` or `FAIL` for each test. It returns a non-zero exit code
only for `FAIL`. A test that needs a missing optional package shows `SKIP` (exit code 77).

The first line of the output shows `SPARK_HOME`. `t_spark_version` shows the Spark that the
tests use. The tests use the source code in `python/`, not the installed package. After you
change the source code, run `pip install .` again before you use a notebook.

### Test list

| Test | What it checks | Data | Optional package |
|---|---|---|---|
| `t_spark_version` | `rdd.map()`, `@udf`, `@pandas_udf`. The SPARK-53759 version table. ANSI off. Arrow setting is `'true'`. A UDF with input slower than 15 seconds. | Small `range()` | — |
| `t_insert_cursor` | All `insert_cursor` functions. Field type map. Field names. Existing feature classes. Dates before 1970. Daylight saving gap. Progress bar and cancel. | Small DataFrames and SQL literals | — |
| `t_insert_df_hex` | `insert_df_hex` | Small DataFrame | `gridhex` |
| `t_northsea` | arcpy to Spark to arcpy, with real data. Each Spark result is compared with plain arcpy and Python. | `NorthSea.gdb` | — |
| `t_parquet_export` | ParquetToolbox export: all field types, part files, a second export to the same folder, `autoCancelling`. No Spark. | Small memory feature class | — |
| `t_mineplant` | CSV with a schema. `toPandas()` with Arrow. Parquet write. A `bool` setting in `config`. | `mineplant_2.txt` | — |
| `t_h3_pandas_udf` | H3 cell index in a pandas UDF | 50,000 random points | `h3` |
| `t_qr` | Three versions of a cell-key UDF give the same result. | 50,000 random extents | `numba` |
| `t_spark_pandas` | Haversine distance in a pandas UDF | 50,000 random point pairs | `numba` |
| `t_mercator` | Web Mercator projection in a pandas UDF | 50,000 random point pairs | `numba` |

After an upgrade of ArcGIS Pro or Spark, run `t_spark_version` first. It fails if Python UDFs
do not work.

### Test datasets

**Real data:**

- **`NorthSea.gdb`**, from the NorthSea ArcGIS Pro project. The test opens it read-only and
  writes only to the `memory` workspace. Spatial reference: EPSG 4230.

  | Feature class | Type | Count |
  |---|---|---|
  | `Wellbores` | Point | 9299 |
  | `Discoveries` | Polygon | 1684 |
  | `Pipelines` | Polyline | 73 |

  The wellbore dates start in 1935. This data found the
  [daylight saving gap](#daylight-saving-gap). The default path is
  `%USERPROFILE%\Documents\ArcGIS\Projects\NorthSea\NorthSea.gdb`. To use a different path, set
  `SPARK_ESRI_NORTHSEA_GDB`. If the file does not exist, the test shows `SKIP`.
  Use `OBJECTID` as the key. `wellbore_name` is not unique.

- **`mineplant_2.txt`**, in this repository. USGS mines and mineral plants in the United
  States. 6785 rows, separated by tabs. Columns: `ID`, `COMMODITY`, `SITE_NAME`,
  `COMPANY_NA`, `STATE_LOCA`, `COUNTY`, `LATITUDE`, `LONGITUDE`, `PLANT_MIN`.

**Synthetic data:** the other tests make their data when they run:

- Random longitude and latitude values from `spark.range(N)` and `rand()`. N is 50,000. To
  change N, set `SPARK_ESRI_TEST_ROWS`.
- Small DataFrames that contain polygons, WKT, points and all Spark field types.
- Timestamp literals: 1901-12-13, 1965-04-01 with a fraction of a second, 2024-02-29, null,
  and 1992-05-03 00:00 in an `America/Bogota` session.

### Test results

The diagram and the first two rows are from Dec 9, 2026 (version 0.14). The other rows are from
Dec 31, 2026 (version 0.15).

<img src="media/test-results.svg" width="600" alt="Smoke test results on ArcGIS Pro 3.8.1 and 3.7.4">

| Computer | ArcGIS Pro | Spark | Package versions | Result |
|---|---|---|---|---|
| Virtual machine | 3.8.1, Python 3.13.18 | Bundled 4.2.0-esri-1 in `arcgispro-py3` | pandas 3.0.3, pyarrow 23.0.1, numba 0.63.1, h3 4.5.0 | 9 passed, 1 skipped |
| Workstation | 3.7.4, Python 3.13.18 | pip pyspark 4.1.3 in `spark_esri` | pandas 3.0.0, pyarrow 22.0.0, numba 0.68.1, h3 4.5.1, gridhex 2.12.1 | 10 passed |
| Virtual machine | 3.8.1 | Bundled 4.2.0-esri-1 in `arcgispro-py3` | Same as row 1 | 9 passed, 1 skipped |
| Workstation | 3.8.0 | Bundled 4.2.0-esri-1 in `arcgispro-py3` | pandas 3.0.3, numba 0.63.1, h3 4.5.0 | 9 passed, 1 skipped |

The skipped test is `t_insert_df_hex`. The stock `arcgispro-py3` environment does not have
`gridhex`.

### Install gridhex from a local copy

`gridhex` is not on PyPI. Install it from GitHub or from a local copy of the repository.

To install from a local copy:

```commandline
pip install <path-to>\grid-hex
```

This also works when the copy is on a mapped drive or a shared drive.

> **Caution:** Do not use `pip install -e` on a mapped drive or a shared drive. It fails in
> two ways:
>
> - With `--use-pep517`, pip changes the drive letter to a UNC path (`\\host\share\...`). Then
>   it stops with `WinError 3`.
> - Without `--use-pep517`, pip uses the old `setup.py develop` path. It reports
>   `Successfully installed`. But it writes `gridhex.egg-link` and an empty
>   `easy-install.pth`, so Python cannot import the package.
>
> Python can import from these drives. Only the path conversion in pip fails.

If you must have an editable install, write the `.pth` file yourself:

```commandline
echo <path-to>\grid-hex\src\main\python > %CONDA_PREFIX%\Lib\site-packages\gridhex-dev.pth
```

The import then uses the local copy. If the drive is not available, the import fails. To
remove the editable install, delete the `.pth` file.

### What the tests do not cover

The tests do not cover notebooks that need one of these items:

- A layer in an open ArcGIS Pro map: `Broadcast`, `Gates`, `Slicks39N`, `Predictions`.
- A GeoAnalytics license.
- A remote Databricks cluster.
- The `sparkgeo` or `esri_spark` jars.
- MinIO.
- A GPU.

Only `arcpy.mp` and map layers need an open project. `insert_cursor` itself does not need one.

## Notebooks

### [Spatial Binning](spark_esri.ipynb)

The notebook uses AIS vessel positions near the Port of Miami. It puts the positions into
square cells and counts the positions in each cell.

<img src="media/Notebook.png" width="600" alt="Spatial binning notebook in ArcGIS Pro">

<img src="media/Pro1.png" width="600" alt="Spatial bins on an ArcGIS Pro map">

### [MicroPathing](micro_path.ipynb)

The notebook uses AIS broadcast points. It makes the path of each vessel from a sequence of
consecutive points.

<img src="media/Micropath1.png" width="600" alt="Micro-paths notebook in ArcGIS Pro">

Use the [range slider](https://pro.arcgis.com/en/pro-app/help/mapping/range/get-started-with-the-range-slider.htm)
on the map to show the micro-paths for a range of hours.

<img src="media/Micropath2.png" width="600" alt="Micro-paths filtered with the range slider">

### [Virtual Gate Crossings](virtual_gates.ipynb)

The notebook joins a large data set of paths with a small data set of virtual gates. It
finds the points where the paths cross the gates.

<img src="media/Gates1.png" width="600" alt="Virtual gates notebook in ArcGIS Pro">

The result shows the crossing points and the statistics for each gate.

<img src="media/Gates2.png" width="600" alt="Gate crossing points and statistics">

### [Remote Execution on Azure Databricks](spark_dbconnect.ipynb) (historical)

The notebook ran Spark on a remote Databricks cluster with `databricks-connect` 6.6. That
version needs Python 3.6, so it cannot run on ArcGIS Pro 3.7 or 3.8. The `spark_dbconnect`
package was removed in version 0.14. The three `spark_dbconnect*.ipynb` notebooks are kept as
a record.

<img src="media/Cluster.png" width="480" alt="Databricks cluster configuration">

### [Predict Taxi Trip Durations](taxi_trips_duration_train.ipynb) and [Map Taxi Trip Duration Errors](taxi_trips_duration_error.ipynb)

The notebooks train a model that predicts taxi trip durations. Then they show the prediction
errors on a map.

<img src="media/TripErrors.png" width="600" alt="Taxi trip duration errors on a map">

## Change log

### 0.15 (Dec 31, 2026)

Tested on ArcGIS Pro 3.8.1 and 3.8.0. See [Test results](#test-results).

- **Slow UDF input.** On Windows, a UDF stopped with `Python worker exited unexpectedly` when its
  input rows took more than 15 seconds. `spark_start` now sets the limit to one day. See
  [UDF input slower than 15 seconds](#udf-input-slower-than-15-seconds).
- **Tests.** `t_spark_version` runs a UDF with input that takes 20 seconds.

### 0.14 (Dec 9, 2026)

Tested on ArcGIS Pro 3.8.1 and 3.7.4. See [Test results](#test-results).

- **Boolean settings.** `spark_start` sends a Python `bool` as `'true'` or `'false'`. This
  applies to the defaults and to `config`. pyspark 4.2 did not use Arrow when the value was
  `'True'`.
- **No false version warning on Pro 3.8.** Pro 3.8 names its jar `spark-core_2.13.jar`.
  `_spark_home_version()` now returns `None` for that name. Version 0.13 read the name as
  version `core_2.13` and showed "mismatched versions" at each start.
- **Daylight saving gap.** `insert_df*` sends timestamps as text. Version 0.13 moved a time in
  a daylight saving gap one hour later. This bug was also present on Pro 3.7.
- **Field names.** `insert_df*` makes column names valid with `arcpy.ValidateFieldName`.
  Before, a column such as `count(1)` stopped the write with `Cannot find field`.
- **Existing feature classes.** Outside the `memory` workspace, `insert_df*` replaces a
  feature class only if `arcpy.env.overwriteOutput` is `True`. Before, it always deleted the
  old feature class first. **This changes behavior:** set `overwriteOutput` to keep the old
  behavior in a file geodatabase.
- **Field types.** `BooleanType`, `ByteType` and `ShortType` become `SHORT`. Before, they
  became `STRING`.
- **`insert_df_progress`.** When the user cancels during the write, it deletes the incomplete
  feature class and returns `None`. Before, it returned the path of the incomplete feature
  class. It does not keep all rows in memory.
- **`insert_df_hex`.** A missing `gridhex` raises `ImportError`. Before, it was an `assert`.
- **`spark_start`.** A second call with `config` or `probe_udf` shows a warning, because the
  running session keeps its settings and the probe does not run. The SPARK-53759 messages give the current advice.
- **ParquetToolbox.**
  - Export works again. pyarrow 22 and later (Pro 3.7 and 3.8) reject Parquet format
    `"2.0"`, so every export failed. The tool now writes format `"2.6"`.
  - Export supports `BigInteger`, `DateOnly`, `TimeOnly` and `TimestampOffset` fields.
  - Export does not write into a local folder that exists and is not empty.
  - Both tools restore `arcpy.env.autoCancelling` when they finish.
- **Removed.** The `spark_dbconnect` package, `dbconnect.yml`, `dbc.sh`, `jn.sh`, `psb.sh`
  and `setup.cfg`. `egg_wheel.sh` builds a wheel with `pip wheel`.
- **Tests.** New checks for all fixes, and the new test `t_parquet_export`. `t_northsea`
  uses `TimestampNTZType` for geodatabase dates.

### 0.13 (Oct 9, 2026)

Tested on ArcGIS Pro 3.7.2 with pyspark 4.1.3. Added `t_northsea`, a test with real data.

- **`SPARK_HOME` is not necessary for a pip `pyspark`.** If `SPARK_HOME` is not set, a
  `pyspark` in the active environment has priority over the Spark in ArcGIS Pro. Before, the
  Python code of `pyspark` was used with the jars of Pro's Spark 4.1.1.
- **A missing `SPARK_HOME` folder gives a warning.** Before, `import spark_esri` failed.
  This occurs when `setx` saved the path of a conda environment that was removed later.
- **Dates before 1970 work in `insert_df*`.** `TimestampNTZType` columns become `DATE`
  fields. Before, they became `STRING` fields.

### Aug 2, 2026: ArcGIS Pro 3.7

Pro 3.7 has Spark 4.1.1 and Python 3.13.

- **Python UDFs do not work on Pro's Spark.** See
  [SPARK-53759](#python-udfs-on-windows-spark-53759).
- **ANSI SQL is off.** Spark 4 sets `spark.sql.ansi.enabled` to true. Then `1/0` gives the
  error `DIVIDE_BY_ZERO`, not null. `spark_start` sets it to `false`, so the notebooks keep
  the Spark 3 behavior. To use ANSI SQL, call `spark_start({"spark.sql.ansi.enabled": True})`.
- **The copy of `spark.java_gateway` is removed.** `pyspark.java_gateway.launch_gateway`
  supports `popen_kwargs`. If your code has `from spark.java_gateway import launch_gateway`,
  change it to `from pyspark.java_gateway import launch_gateway`.

### Older notes

- **Before Oct 9, 2026:** tested on ArcGIS Pro 3.7.1, Python 3.13.13, with pyspark 4.1.3,
  pandas 3.0.0, numpy 2.3.5, pyarrow 22.0.0, numba 0.66.0 and h3 4.5.0. Six tests passed.

- **Oct 25, 2022:** support for Pro 3.1. The SparkGeo2 notebook shows Apache Arrow.
- **Apr 12, 2022:** Pro 2.9 needs `PYSPARK_PYTHON`. It must be the `python.exe` of the active
  conda environment, for example
  `C:\Users\%USERNAME%\AppData\Local\ESRI\conda\envs\spark_esri\python.exe`.
  `CONDA_DEFAULT_ENV` is not sufficient.
- **Dec 16, 2021:** `SPARK_HOME` can replace the Spark in ArcGIS Pro.
- **Oct 30, 2021:** Pro 2.8 keeps the active conda environment in the registry value
  `HKEY_CURRENT_USER\SOFTWARE\ESRI\ArcGISPro\PythonCondaEnv`.
- **Oct 27, 2021:** Pro 2.8.3 removed `%LOCALAPPDATA%\ESRI\conda\envs\proenv.txt`. It uses
  `CONDA_DEFAULT_ENV`.
- **Sep 16, 2021 (obsolete):** a patch for Pro 2.8.3 cloned
  `https://github.com/kontext-tech/winutils` to `C:\`. It set `HADOOP_HOME` to
  `C:\winutils\hadoop-3.3.0` and added `%HADOOP_HOME%\bin` to `PATH`. ArcGIS Pro now ships
  `winutils.exe`, so this patch is not necessary.
- **Pro 2.6 and 2.7 (obsolete):** Pro 2.7 had a problem with pyarrow. Esri fixed it in 2.8.

## TODO

- Add a test for the ParquetToolbox import tool. It needs an open ArcGIS Pro project.

## References

- https://github.com/kontext-tech/winutils
- https://github.com/cdarlint/winutils
- https://github.com/steveloughran/winutils
- https://www.geeksforgeeks.org/check-if-two-given-line-segments-intersect/
- https://www.kite.com/python/answers/how-to-check-if-two-line-segments-intersect-in-python
- https://pandas.pydata.org/pandas-docs/stable/development/extending.html
- https://pandas.pydata.org/pandas-docs/stable/user_guide/style.html
- https://www.esri.com/arcgis-blog/products/arcgis-pro/health/use-proximity-tracing-to-identify-possible-contact-events/
- https://marinecadastre.gov/ais/
- https://www.movable-type.co.uk/scripts/latlong.html
- https://www.kaggle.com/c/nyc-taxi-trip-duration/data
- https://developers.google.com/maps/documentation/utilities/polylinealgorithm
- https://nvidia.github.io/spark-rapids
- https://github.com/nvidia/spark-rapids
- https://github.com/quantopian/qgrid
- https://gist.github.com/rkaneko/dd2fae35149a29405d5e287ccd62677f (Put a Parquet file on MinIO with pyarrow and s3fs)
- https://towardsdatascience.com/installing-apache-pyspark-on-windows-10-f5f0c506bea1
- https://issues.apache.org/jira/browse/SPARK-53759
- https://support.esri.com/en-us/knowledge-base/pyspark-crashes-with-python-3-12-on-windows-000039267
