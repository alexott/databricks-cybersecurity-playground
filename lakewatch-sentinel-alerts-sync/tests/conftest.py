import os
import pathlib
import sys
import time

# Pipeline modules live under src/, as on Databricks.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "src"))
# The test signal script lives under scripts/.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "scripts"))
# Spark's Python workers must run the same interpreter as the tests.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
# PySpark converts naive datetimes using the process time zone; keep it equal to the
# Spark session time zone (UTC, pytest.ini) so expected values don't depend on the machine.
os.environ["TZ"] = "UTC"
time.tzset()
