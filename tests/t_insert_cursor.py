"""Headless tests for python/insert_cursor - no open ArcGIS Pro project needed.

These functions only touch arcpy.management.CreateFeatureclass and arcpy.da.InsertCursor
against the in-memory workspace, all of which work in standalone arcpy. What genuinely
requires a live Pro project is arcpy.mp and named map layers, which insert_cursor never
uses - so the whole module is testable here, including the three functions that have no
callers anywhere in the repo (insert_df_xy, insert_df_hex, insert_df_progress).

Every feature class is written to the "memory" workspace and deleted afterwards.
"""
import datetime
import decimal
import os
import itertools
import tempfile
from unittest import mock

import arcpy

from _harness import check, report, start, stop  # first: puts python/ on sys.path

import spark_esri  # noqa: F401 - puts Pro's bundled pyspark on sys.path when it is not pip installed
from pyspark.sql.types import (BinaryType, BooleanType, DateType, DecimalType, DoubleType,
                               FloatType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)


import insert_cursor as ic

SR = 3857
sr = arcpy.SpatialReference(SR)


def square(x, y, size=10.0):
    """A closed square polygon, as arcpy geometry."""
    return arcpy.Polygon(
        arcpy.Array([arcpy.Point(x, y), arcpy.Point(x, y + size),
                     arcpy.Point(x + size, y + size), arcpy.Point(x + size, y)]), sr)


def fc_rows(name, fields, ws="memory"):
    # Always under `with` - an unreleased SearchCursor holds a schema lock and makes the
    # later arcpy.management.Delete in cleanup() fail intermittently.
    with arcpy.da.SearchCursor(os.path.join(ws, name), fields) as cur:
        return [tuple(r) for r in cur]


def count(name):
    return int(arcpy.management.GetCount(f"memory/{name}")[0])


def cleanup(*names):
    for n in names:
        arcpy.management.Delete(f"memory/{n}")


spark, sql = start()
try:
    report("arcpy version", arcpy.GetInstallInfo()["Version"])
    report("license", arcpy.ProductInfo())

    # ---------------------------------------------------------------- _df_to_fields
    # The Spark type -> Esri field type mapping, including the leading-columns offset.
    typed = spark.createDataFrame(
        [(b"", 1, 2, 3.0, 4.0, decimal.Decimal("5.0"), datetime.date(2020, 1, 1),
          datetime.datetime(2020, 1, 1, 12, 0), "s", True)],
        schema=StructType([
            StructField("shape", BinaryType()), StructField("i", IntegerType()),
            StructField("l", LongType()), StructField("f", FloatType()),
            StructField("d", DoubleType()), StructField("dec", DecimalType(10, 2)),
            StructField("date", DateType()), StructField("ts", TimestampType()),
            StructField("s", StringType()), StructField("b", BooleanType()),
        ]))
    check("_df_to_fields skips leading shape column",
          ic._df_to_fields(typed, 1),
          [("i", "LONG"), ("l", "LONG"), ("f", "DOUBLE"), ("d", "DOUBLE"),
           ("dec", "DOUBLE"), ("date", "DATE"), ("ts", "DATE"), ("s", "STRING"),
           ("b", "SHORT")])
    check("_df_to_fields honours an offset of 2",
          [n for n, _ in ic._df_to_fields(typed, 2)],
          ["l", "f", "d", "dec", "date", "ts", "s", "b"])
    # Small integers and booleans are numbers in Esri too, not text.
    small = sql("select 1.0D x, 2.0D y, cast(7 as smallint) s, cast(-3 as tinyint) t, true flag")
    check("_df_to_fields maps smallint/tinyint/boolean to SHORT",
          ic._df_to_fields(small, 2), [("s", "SHORT"), ("t", "SHORT"), ("flag", "SHORT")])
    ic.insert_df_xy(small, "TestSmall", ws="memory", spatial_reference=SR)
    check("smallint/tinyint/boolean round-trip as numbers", fc_rows("TestSmall", ["s", "t", "flag"]),
          [(7, -3, 1)])

    # Spark names an unaliased aggregate 'count(1)'; ArcGIS renames the field it creates, so
    # the cursor must write with the validated name, not the Spark one.
    agg = sql("select 'POINT (1 2)' wkt, count(1), avg(id) from range(4) group by 1")
    ic.insert_df(agg, "TestAgg", ws="memory", spatial_reference=4326,
                 shape_type="POINT", shape_format="WKT")
    check("unaliased aggregate columns are written", fc_rows("TestAgg", ["count_1_", "avg_id_"]),
          [(4, 1.5)])

    check("_df_to_fields maps timestamp_ntz to DATE",
          ic._df_to_fields(sql("select 1 shape, timestamp_ntz'2020-01-01 00:00:00' ntz"), 1),
          [("ntz", "DATE")])

    # ---------------------------------------------------------------- insert_df (WKB)
    polys = spark.createDataFrame(
        [(bytes(square(0, 0).WKB), 10, "alpha"),
         (bytes(square(100, 100).WKB), 20, "beta")],
        schema=StructType([StructField("shape", BinaryType()),
                           StructField("pop", LongType()),
                           StructField("label", StringType())]))
    ic.insert_df(polys, "TestBins", ws="memory", spatial_reference=SR, shape_type="POLYGON")
    check("insert_df row count", count("TestBins"), 2)
    check("insert_df attributes round-trip",
          sorted(fc_rows("TestBins", ["pop", "label"])),
          [(10, "alpha"), (20, "beta")])
    desc = arcpy.Describe("memory/TestBins")
    check("insert_df shape type", desc.shapeType, "Polygon")
    check("insert_df spatial reference", desc.spatialReference.factoryCode, SR)
    with arcpy.da.SearchCursor("memory/TestBins", ["SHAPE@"]) as cur:
        areas = sorted(round(r[0].area) for r in cur)
    check("insert_df geometry survived (two 10x10 squares)", areas, [100, 100])

    # ---------------------------------------------------------------- insert_df (WKT)
    wkt = spark.createDataFrame(
        [(square(0, 0).WKT, 1)],
        schema=StructType([StructField("shape", StringType()),
                           StructField("pop", LongType())]))
    ic.insert_df(wkt, "TestWkt", ws="memory", spatial_reference=SR,
                 shape_type="POLYGON", shape_format="WKT")
    check("insert_df WKT row count", count("TestWkt"), 1)
    with arcpy.da.SearchCursor("memory/TestWkt", ["SHAPE@"]) as cur:
        wkt_area = round(next(iter(cur))[0].area)
    check("insert_df WKT geometry area", wkt_area, 100)

    # ---------------------------------------------------------------- insert_df_xy
    pts = spark.createDataFrame(
        [(0.0, 0.0, "origin"), (100.5, -200.25, "somewhere")],
        schema=StructType([StructField("x", DoubleType()), StructField("y", DoubleType()),
                           StructField("name", StringType())]))
    ic.insert_df_xy(pts, "TestPoints", ws="memory", spatial_reference=SR)
    check("insert_df_xy row count", count("TestPoints"), 2)
    check("insert_df_xy shape type", arcpy.Describe("memory/TestPoints").shapeType, "Point")
    with arcpy.da.SearchCursor("memory/TestPoints", ["SHAPE@X", "SHAPE@Y", "name"]) as cur:
        coords = sorted((round(r[0], 2), round(r[1], 2), r[2]) for r in cur)
    check("insert_df_xy coordinates round-trip", coords,
          [(0.0, 0.0, "origin"), (100.5, -200.25, "somewhere")])

    # ---------------------------------------------------------------- pre-1970 dates
    # pyspark's row path uses datetime.fromtimestamp(), which raises OSError [Errno 22] on
    # Windows for a negative epoch; insert_cursor must ship timestamps around it. Built in
    # SQL because createDataFrame() from python rows hits the same bug via time.mktime().
    old = sql("""select 1.0D x, 2.0D y,
                        timestamp'1965-04-01 13:30:00.25' ts,
                        timestamp_ntz'1901-12-13 00:00:01' ntz,
                        timestamp'2024-02-29 23:59:59' recent,
                        cast(null as timestamp) nothing""")
    ic.insert_df_xy(old, "TestOldDates", ws="memory", spatial_reference=SR)
    check("pre-1970 timestamps round-trip",
          fc_rows("TestOldDates", ["ts", "ntz", "recent", "nothing"]),
          [(datetime.datetime(1965, 4, 1, 13, 30, 0, 250000), datetime.datetime(1901, 12, 13, 0, 0, 1),
            datetime.datetime(2024, 2, 29, 23, 59, 59), None)])

    # A wall time inside a DST gap of the session zone: Colombia jumped 00:00 -> 01:00 on
    # 1992-05-03. Converting through the zone (timestampdiff) returned 01:00.
    zone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/Bogota")
    try:
        gap = sql("select 1.0D x, 2.0D y, timestamp_ntz'1992-05-03 00:00:00' ntz")
        ic.insert_df_xy(gap, "TestDstGap", ws="memory", spatial_reference=SR)
    finally:
        spark.conf.set("spark.sql.session.timeZone", zone)
    check("DST-gap wall time round-trips", fc_rows("TestDstGap", ["ntz"]),
          [(datetime.datetime(1992, 5, 3, 0, 0),)])

    # ---------------------------------------------------------------- insert_df_progress
    # Same contract as insert_df, but drives Pro's progress bar and returns the fc path
    # (or None if the user cancelled). The progressor APIs are no-ops outside a GP tool,
    # so this runs headless just fine.
    # It sets arcpy.env.autoCancelling=False while it polls arcpy.env.isCancelled itself,
    # so assert it RESTORES the caller's value - asserting False here would instead pin the
    # leak this used to have, and would invert the moment the leak was fixed.
    arcpy.env.autoCancelling = True
    out = ic.insert_df_progress(polys, "TestProgress", ws="memory",
                                spatial_reference=SR, shape_type="POLYGON")
    check("insert_df_progress returns the fc path", out, "memory\\TestProgress")
    check("insert_df_progress row count", count("TestProgress"), 2)
    check("insert_df_progress attributes",
          sorted(fc_rows("TestProgress", ["pop", "label"])),
          [(10, "alpha"), (20, "beta")])
    check("insert_df_progress restores autoCancelling=True", arcpy.env.autoCancelling, True)
    arcpy.env.autoCancelling = False
    ic.insert_df_progress(polys, "TestProgress", ws="memory",
                          spatial_reference=SR, shape_type="POLYGON")
    check("insert_df_progress restores autoCancelling=False", arcpy.env.autoCancelling, False)

    # A cancel during the write must return None, not the path of a half-written layer.
    # The first read of isCancelled (the pre-check) says no; the third one says yes.
    # isCancelled is a property on the class of arcpy.env.
    reads = itertools.count(1)
    with mock.patch.object(type(arcpy.env), "isCancelled", property(lambda _self: next(reads) >= 3)):
        out = ic.insert_df_progress(sql("select wkt, id from (select 'POINT (1 2)' wkt, id from range(10))"),
                                    "TestCancel", ws="memory", spatial_reference=4326,
                                    shape_type="POINT", shape_format="WKT")
    check("insert_df_progress returns None on a cancel during the write", out, None)
    check("the half-written feature class is deleted", arcpy.Exists("memory/TestCancel"), False)

    # ---------------------------------------------------------------- existing output
    # Outside 'memory', an existing feature class is replaced only when overwriteOutput is
    # on - and the check happens before any row is written, so the old data survives.
    gdb = arcpy.management.CreateFileGDB(tempfile.mkdtemp(), "ic_test.gdb")[0]
    pts = sql("select 1.0D x, 2.0D y, 1 n")
    previous_overwrite = arcpy.env.overwriteOutput
    try:
        arcpy.env.overwriteOutput = False
        ic.insert_df_xy(pts, "Keep", ws=gdb, spatial_reference=SR)
        raised = None
        try:
            ic.insert_df_xy(sql("select 3.0D x, 4.0D y, 2 n"), "Keep", ws=gdb, spatial_reference=SR)
        except RuntimeError as ex:
            raised = ex
        check("existing gdb feature class is not replaced without overwriteOutput",
              raised is not None and "overwriteOutput" in str(raised), True)
        check("the existing rows survive", fc_rows("Keep", ["n"], gdb), [(1,)])
        arcpy.env.overwriteOutput = True
        ic.insert_df_xy(sql("select 3.0D x, 4.0D y, 2 n"), "Keep", ws=gdb, spatial_reference=SR)
        check("overwriteOutput=True replaces it", fc_rows("Keep", ["n"], gdb), [(2,)])
        # 'memory' always replaces, so re-running a notebook cell keeps working.
        arcpy.env.overwriteOutput = False
        ic.insert_df_xy(pts, "TestRerun", ws="memory", spatial_reference=SR)
        ic.insert_df_xy(pts, "TestRerun", ws="memory", spatial_reference=SR)
        check("memory output is replaced even without overwriteOutput", count("TestRerun"), 1)
    finally:
        arcpy.env.overwriteOutput = previous_overwrite
        arcpy.management.Delete(gdb)

    # ---------------------------------------------------------------- low-level cursors
    fields = [("pop", "LONG"), ("label", "STRING")]
    with ic.insert_cursor("TestRaw", list(fields), ws="memory",
                          spatial_reference=SR, shape_type="POLYGON") as cur:
        cur.insertRow((square(0, 0).WKB, 7, "raw"))
    check("insert_cursor row count", count("TestRaw"), 1)
    check("insert_cursor attributes", fc_rows("TestRaw", ["pop", "label"]), [(7, "raw")])

    ic.insert_rows([(square(0, 0).WKB, 1, "a"), (square(20, 20).WKB, 2, "b")],
                   "TestRows", list(fields), ws="memory",
                   spatial_reference=SR, shape_type="POLYGON")
    check("insert_rows row count", count("TestRows"), 2)

    with ic.insert_cursor_xy("TestRawXY", [("name", "STRING")], ws="memory",
                             spatial_reference=SR) as cur:
        cur.insertRow((5.0, 6.0, "p"))
    check("insert_cursor_xy row count", count("TestRawXY"), 1)

    ic.insert_rows_xy([(1.0, 2.0, "a"), (3.0, 4.0, "b")], "TestRowsXY",
                      [("name", "STRING")], ws="memory", spatial_reference=SR)
    check("insert_rows_xy row count", count("TestRowsXY"), 2)

    # ---------------------------------------------------------------- insert_df_hex guard
    # gridhex (https://github.com/mraad/grid-hex) is GitHub-only, not on PyPI. The guard must
    # raise ImportError with an actionable message - not an assert, which python -O strips.
    # Pretend it is missing so the guard is checked on every machine; the functional insert
    # path lives in t_insert_df_hex.py, which SKIPs when gridhex is really missing.
    hexes = spark.createDataFrame(
        [(0, 5)], schema=StructType([StructField("nume", LongType()),
                                     StructField("pop", LongType())]))
    raised = None
    with mock.patch.object(ic, "gridhex_imported", False):
        try:
            ic.insert_df_hex(hexes, "TestHex", 100.0, ws="memory")
        except ImportError as ex:  # the guard we want
            raised = ex
    # Assert OUTSIDE the try, so a sentinel cannot be caught by our own except clause.
    assert raised is not None, "insert_df_hex must raise ImportError when gridhex is missing"
    assert "grid-hex" in str(raised), f"guard message should name the package: {raised}"
    print("  ok  insert_df_hex guards on missing gridhex")

    cleanup("TestBins", "TestWkt", "TestPoints", "TestOldDates", "TestProgress",
            "TestRaw", "TestRows", "TestRawXY", "TestRowsXY", "TestSmall", "TestAgg",
            "TestCancel", "TestRerun", "TestDstGap")
finally:
    stop()

print("PASS")
