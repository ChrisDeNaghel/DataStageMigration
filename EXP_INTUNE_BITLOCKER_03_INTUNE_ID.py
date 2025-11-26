# Databricks notebook source
# Code converted on 2025-11-26 11:54:35
import os
from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark import SparkContext
from pyspark.sql.functions import lit, to_timestamp, when, expr, col, explode
from databricks_conversion_supplements import DatabricksConversionSupplements


# COMMAND ----------

dbutils.widgets.text(name = 'psGlobal', defaultValue = '')
psGlobal = dbutils.widgets.get("psGlobal")

dbutils.widgets.text(name = 'ps_Target_ConnectionString', defaultValue = '')
ps_Target_ConnectionString = dbutils.widgets.get("ps_Target_ConnectionString")

dbutils.widgets.text(name = 'ps_Target_Username', defaultValue = '')
ps_Target_Username = dbutils.widgets.get("ps_Target_Username")

dbutils.widgets.text(name = 'ps_Target_Password', defaultValue = '')
ps_Target_Password = dbutils.widgets.get("ps_Target_Password")


# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES, Type SOURCE Original node name EXP_F_SAAS_INSTALLATIES_2, link EXP_F_SAAS_INSTALLATIES
EXP_F_SAAS_INSTALLATIES = spark.sql(f"""
SELECT
si.expfsinst_id,
nvl(cisys.expdcistin_id, - 1) expdcistin_id
FROM
staging_area.exp_f_saas_installaties si
JOIN staging_area.exp_d_ci_systemen_intune cisys ON cisys.intune_ci_systeem_id = si.intune_ci_systeem_id
WHERE
( si.intune_ci_systeem_id IS NOT NULL
AND nvl(si.expdcistin_id, - 1) = - 1 )
""")
EXP_F_SAAS_INSTALLATIES.createOrReplaceTempView("EXP_F_SAAS_INSTALLATIES")


# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES1, Type TARGET 
# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES1, Type UPDATE 
spark.sql(f"""MERGE INTO "STAGING_AREA"."EXP_F_SAAS_INSTALLATIES"
USING EXP_F_SAAS_INSTALLATIES ON ("STAGING_AREA"."EXP_F_SAAS_INSTALLATIES".EXPFSINST_ID = EXP_F_SAAS_INSTALLATIES.EXPFSINST_ID)
WHEN MATCHED THEN UPDATE
SET
EXPDCISTIN_ID = EXP_F_SAAS_INSTALLATIES.EXPDCISTIN_ID""")
