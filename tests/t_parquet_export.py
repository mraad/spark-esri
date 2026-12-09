"""Headless test for tools/ParquetToolbox.pyt - the Export tool, no Spark, no open Pro project.

Loads the .pyt as a module and calls ExportTool.execute() with stand-in parameter objects, so
it exercises the real write path (pq.write_table with flavor="spark"). The Import tool needs
arcpy.mp.ArcGISProject("current"), i.e. a live Pro project, so it is not covered here.
"""
import datetime
import importlib.machinery
import importlib.util
import os
import tempfile
from types import SimpleNamespace

import arcpy

from _harness import check, report, repo_root, require

pq = require("pyarrow.parquet", "pyarrow ships with ArcGIS Pro.")

path = os.path.join(repo_root(), "tools", "ParquetToolbox.pyt")
loader = importlib.machinery.SourceFileLoader("parquet_toolbox", path)
spec = importlib.util.spec_from_loader("parquet_toolbox", loader)
toolbox = importlib.util.module_from_spec(spec)
loader.exec_module(toolbox)


def export(source, folder, batch_size=2):
    params = [SimpleNamespace(valueAsText=source, value=source),
              SimpleNamespace(value=folder),
              SimpleNamespace(value=True),     # output shape
              SimpleNamespace(value="WKB"),
              SimpleNamespace(value=batch_size)]
    toolbox.ExportTool().execute(params, None)


def parts(folder):
    return sorted(f for f in os.listdir(folder) if f.startswith("part-"))


arcpy.env.extent = None  # a set extent would make the tool run SelectLayerByLocation
report("arcpy version", arcpy.GetInstallInfo()["Version"])

# ------------------------------------------------------------------ source with every type
src = arcpy.management.CreateFeatureclass("memory", "pq_src", "POINT",
                                          spatial_reference=arcpy.SpatialReference(4326))[0]
for name, ftype in (("n", "LONG"), ("big", "BIGINTEGER"), ("d", "DATE"), ("donly", "DATEONLY"),
                    ("tonly", "TIMEONLY"), ("tso", "TIMESTAMPOFFSET"), ("label", "TEXT")):
    arcpy.management.AddField(src, name, ftype)
utc_minus_5 = datetime.timezone(datetime.timedelta(hours=-5))
rows = [
    ((1.0, 2.0), 1, 2 ** 40, datetime.datetime(1935, 7, 27), datetime.date(1935, 7, 27),
     datetime.time(13, 30, 15), datetime.datetime(1992, 5, 3, 0, 0, tzinfo=utc_minus_5), "a"),
    ((3.0, 4.0), 2, -5, datetime.datetime(2024, 2, 29, 23, 59, 59), datetime.date(2024, 2, 29),
     datetime.time(0, 0), datetime.datetime(2024, 1, 1, 12, 0, tzinfo=datetime.timezone.utc), "b"),
    ((5.0, 6.0), 3, None, None, None, None, None, None),
]
fields = ["SHAPE@XY", "n", "big", "d", "donly", "tonly", "tso", "label"]
with arcpy.da.InsertCursor(src, fields) as cur:
    for row in rows:
        cur.insertRow(row)

folder = os.path.join(tempfile.mkdtemp(), "out.prq")
previous = arcpy.env.autoCancelling
arcpy.env.autoCancelling = True
try:
    export(src, folder)
    check("export restores autoCancelling=True", arcpy.env.autoCancelling, True)

    # 3 rows in batches of 2 -> 2 part files.
    check("part files", parts(folder), ["part-00000.parquet", "part-00001.parquet"])
    table = pq.read_table(folder)
    check("row count", table.num_rows, 3)
    got = sorted(table.to_pylist(), key=lambda r: r["n"])
    check("LONG", [r["n"] for r in got], [1, 2, 3])
    check("BIGINTEGER", [r["big"] for r in got], [2 ** 40, -5, None])
    check("DATE (before 1970)", [r["d"] for r in got],
          [datetime.datetime(1935, 7, 27), datetime.datetime(2024, 2, 29, 23, 59, 59), None])
    check("DATEONLY", [r["donly"] for r in got],
          [datetime.date(1935, 7, 27), datetime.date(2024, 2, 29), None])
    check("TIMEONLY", [r["tonly"] for r in got],
          [datetime.time(13, 30, 15), datetime.time(0, 0), None])
    # TimestampOffset is stored as the UTC instant; the original offset is not kept, and
    # flavor="spark" writes Spark's legacy timestamp, which carries no time zone label.
    check("TIMESTAMPOFFSET as UTC instant", [r["tso"] for r in got],
          [datetime.datetime(1992, 5, 3, 5, 0), datetime.datetime(2024, 1, 1, 12, 0), None])
    check("TEXT", [r["label"] for r in got], ["a", "b", None])
    check("shape column is WKB", all(isinstance(r["Shape@WKB"], bytes) for r in got), True)

    # A second export to the same folder must not mix new files with old ones.
    arcpy.management.DeleteRows(src)
    with arcpy.da.InsertCursor(src, fields) as cur:
        cur.insertRow(rows[0])
    export(src, folder)
    check("existing folder is refused: files unchanged", parts(folder),
          ["part-00000.parquet", "part-00001.parquet"])
    check("existing folder is refused: rows unchanged", pq.read_table(folder).num_rows, 3)
    check("refused export restores autoCancelling=True", arcpy.env.autoCancelling, True)

    arcpy.env.autoCancelling = False
    export(src, os.path.join(tempfile.mkdtemp(), "out2.prq"))
    check("export restores autoCancelling=False", arcpy.env.autoCancelling, False)
finally:
    arcpy.env.autoCancelling = previous
    arcpy.management.Delete(src)

print("PASS")
