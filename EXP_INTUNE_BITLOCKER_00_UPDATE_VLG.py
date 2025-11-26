# Databricks notebook source
# Code converted on 2025-11-26 11:54:29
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
# Component DSLink1, Type SOURCE Original node name EXP_F_SAAS_INSTALLATIES_2, link DSLink1
DSLink1 = spark.sql(f"""
SELECT  SAAS.EXPFSINST_ID
FROM    STAGING_AREA.EXP_F_SAAS_INSTALLATIES SAAS,
STAGING_AREA.STG_D_BRONSYSTEMEN BS
WHERE   BS.BRONSYSTEEM_NM = 'Bitlocker'
AND     BS.D_BRONSYS_ID = SAAS.D_BRONSYS_ID
AND     SAAS.VERWIJDER_VLG = 'N'
AND     SAAS.ACTIEF_VLG    = 'J'
AND     SAAS.EXPFSINST_ID <> -1
""")
DSLink1.createOrReplaceTempView("DSLink1")


# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES, Type TRANSFORMATION Original node name MappingToStream, link EXP_F_SAAS_INSTALLATIES
EXP_F_SAAS_INSTALLATIES = spark.sql(f"""
SELECT
DSLink1.EXPFSINST_ID as EXPFSINST_ID,
'N' as ACTIEF_VLG
FROM
DSLink1""")
EXP_F_SAAS_INSTALLATIES.createOrReplaceTempView("EXP_F_SAAS_INSTALLATIES")


# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES1, Type TARGET 
# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES1, Type UPDATE 
spark.sql(f"""MERGE INTO STAGING_AREA.EXP_F_SAAS_INSTALLATIES
USING EXP_F_SAAS_INSTALLATIES ON (STAGING_AREA.EXP_F_SAAS_INSTALLATIES.EXPFSINST_ID = EXP_F_SAAS_INSTALLATIES.EXPFSINST_ID)
WHEN MATCHED THEN UPDATE
SET
ACTIEF_VLG = EXP_F_SAAS_INSTALLATIES.ACTIEF_VLG""")
