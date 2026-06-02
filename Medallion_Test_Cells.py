# Databricks notebook source
  # Top cell of the test notebook
%pip install -e /Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task
dbutils.library.restartPython()

# COMMAND ----------

 import os, sys

# Workspace filesystem can't create __pycache__ — must be set before pytest imports.
os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
sys.dont_write_bytecode = True

# Make wind_pipeline importable even if the editable wheel install didn't land.
src_path = "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/src"
if src_path not in sys.path:
    sys.path.insert(0, src_path)

import pytest

exit_code = pytest.main([
    "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/tests/unit/test_bronze_clean.py",
    "-v",
    "--tb=short",   
    "-p", "no:cacheprovider",
])
print(f"\nexit code: {exit_code}")

# COMMAND ----------

import os, sys

os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
sys.dont_write_bytecode = True
src_path = "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/src"
if src_path not in sys.path:
    sys.path.insert(0, src_path)

import pytest
exit_code = pytest.main([
    "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/tests/unit/test_gold_summary.py",
    "-v", "--tb=short", "-p", "no:cacheprovider",
])
print(f"\nexit code: {exit_code}")

# COMMAND ----------

import os, sys
os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
sys.dont_write_bytecode = True
src_path = "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/src"
if src_path not in sys.path:
    sys.path.insert(0, src_path)

import pytest
exit_code = pytest.main([
    "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/tests/unit/test_gold_anomalies.py",
    "-v", "--tb=short", "-p", "no:cacheprovider",
])
print(f"\nexit code: {exit_code}")

# COMMAND ----------

import os, sys
os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
sys.dont_write_bytecode = True
src_path = "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/src"
if src_path not in sys.path:
    sys.path.insert(0, src_path)

import pytest
exit_code = pytest.main([
    "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/tests/unit",
    "-v", "--tb=short", "-p", "no:cacheprovider",
])
print(f"\nexit code: {exit_code}")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS wind_dev;
# MAGIC CREATE SCHEMA  IF NOT EXISTS wind_dev.raw;
# MAGIC CREATE SCHEMA  IF NOT EXISTS wind_dev.silver;
# MAGIC CREATE SCHEMA  IF NOT EXISTS wind_dev.gold;
# MAGIC CREATE VOLUME  IF NOT EXISTS wind_dev.raw.turbines;

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/wind_dev/raw/turbines/'

# COMMAND ----------

import os, sys
os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
sys.dont_write_bytecode = True
src = "/Workspace/Users/freddielutu@gmail.com/Colibri_Tech_Task/src"
if src not in sys.path:
    sys.path.insert(0, src)

from wind_pipeline.entrypoints import ingest_clean, summarise, detect_anomalies

# Bronze + silver: read CSVs, clean, write wind_dev.silver.power_readings
ingest_clean([
    "--source-volume", "/Volumes/wind_dev/raw/turbines",
    "--catalog", "wind_dev",
])

# Gold summary: write wind_dev.gold.daily_summary
summarise(["--catalog", "wind_dev"])

# Gold anomalies: write wind_dev.gold.daily_anomalies
detect_anomalies([
    "--catalog", "wind_dev",
    "--std-threshold", "2.0",
])

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1) Sanity: cleaned readings count + impossible values purged
# MAGIC SELECT COUNT(*) AS rows,
# MAGIC         MIN(power_output) AS min_p,
# MAGIC         MAX(power_output) AS max_p,
# MAGIC         SUM(CASE WHEN power_output < 0 THEN 1 ELSE 0 END) AS negatives
# MAGIC FROM wind_dev.silver.power_readings;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2) Summary stats per turbine for the first day
# MAGIC SELECT turbine_id, period_date,
# MAGIC         ROUND(min_power_output, 3) AS min_mw,
# MAGIC         ROUND(max_power_output, 3) AS max_mw,
# MAGIC         ROUND(avg_power_output, 3) AS avg_mw,
# MAGIC         sample_count
# MAGIC FROM wind_dev.gold.daily_summary
# MAGIC WHERE period_date = (SELECT MIN(period_date) FROM wind_dev.gold.daily_summary)
# MAGIC ORDER BY turbine_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3) Top 5 worst anomalies across the whole month
# MAGIC SELECT turbine_id, period_date,
# MAGIC         ROUND(avg_power_output, 3) AS avg_mw,
# MAGIC         ROUND(fleet_mean_power, 3) AS fleet_mean,
# MAGIC         ROUND(z_score, 2)          AS z
# MAGIC FROM wind_dev.gold.daily_anomalies
# MAGIC WHERE is_anomaly = true
# MAGIC ORDER BY ABS(z_score) DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 4) Anomalies per day
# MAGIC SELECT period_date, COUNT(*) AS flagged
# MAGIC FROM wind_dev.gold.daily_anomalies
# MAGIC WHERE is_anomaly = true
# MAGIC GROUP BY period_date
# MAGIC ORDER BY period_date;