# Databricks notebook source
# Code converted on 2025-11-26 11:54:31
import os
from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark import SparkContext
from pyspark.sql.functions import lit, to_timestamp, when, expr, col, explode
from databricks_conversion_supplements import DatabricksConversionSupplements


# COMMAND ----------

dbutils.widgets.text(name = 'V_D_BRONSYS_ID', defaultValue = '')
V_D_BRONSYS_ID = dbutils.widgets.get("V_D_BRONSYS_ID")

dbutils.widgets.text(name = 'psGlobal_PROJECT_INCOMING', defaultValue = '')
psGlobal_PROJECT_INCOMING = dbutils.widgets.get("psGlobal_PROJECT_INCOMING")

dbutils.widgets.text(name = 'ps_Target_ConnectionString', defaultValue = '')
ps_Target_ConnectionString = dbutils.widgets.get("ps_Target_ConnectionString")

dbutils.widgets.text(name = 'ps_Target_Username', defaultValue = '')
ps_Target_Username = dbutils.widgets.get("ps_Target_Username")

dbutils.widgets.text(name = 'ps_Target_Password', defaultValue = '')
ps_Target_Password = dbutils.widgets.get("ps_Target_Password")


# COMMAND ----------
# Component DSLink2, Type SOURCE Original node name Bitlocker_Software, link DSLink2
DSLink2 = spark.read.format('csv').option('header', 'false').load(f'''%PATH%''')
# Conforming fields names to the component layout
DSLink2_conformed_cols = ["AZDeviceID_Azure", "IntuneDeviceID_Intune", "DisplayName_Intune", "Device_OSDrive_Status_Calculated", "NumberOfDrives_Device", "EncryptedDrives_Device", "UnecryptedDrives_Device", "LatestAzureKey_Azure", "WhenCreatedInAzure_Azure", "DetectionRecoveryKey_Device", "DetectionLastReportDate_Device", "PresentKeys_Calculated", "MissingKeys_Calculated"]
DSLink2 = DatabricksConversionSupplements.conform_df_columns(DSLink2,DSLink2_conformed_cols)
DSLink2.createOrReplaceTempView("DSLink2")


# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES, Type TRANSFORMATION Original node name MappingToStream, link EXP_F_SAAS_INSTALLATIES
EXP_F_SAAS_INSTALLATIES = spark.sql(f"""
SELECT
'' as DOMEIN_NM,
'' as OS_BSCH,
UPPER(DSLink2.DisplayName_Intune) as SYSTEEM_NM,
'Intune Configuration Profile' as SOFTWARE_NM,
'' as VERSIE_NM,
IF ( DSLink2.WhenCreatedInAzure_Azure IS NOT NULL , IF ( CASE  WHEN ISNOTNULL('date') AND NOT ISNAN('date') THEN amount    ELSE 'date'   END , date_format(cast(DSLink2.WhenCreatedInAzure_Azure as date), 'YYYY-MM-DD') , NULL ) , NULL ) as REGISTRATIE_DTM,
'{V_D_BRONSYS_ID}' as D_BRONSYS_ID,
'N' as VERWIJDER_VLG,
'Bitlocker' as SOFTWARE_TP,
- 1 as D_ENTITEIT_ID,
- 1 as D_PERSN_ID,
- 1 as D_FYS_SYST_ID,
'J' as ACTIEF_VLG,
'-' as USER_ID,
IF ( DSLink2.DetectionLastReportDate_Device IS NOT NULL , IF ( CASE  WHEN ISNOTNULL('date') AND NOT ISNAN('date') THEN amount    ELSE 'date'   END , date_format(cast(DSLink2.DetectionLastReportDate_Device as date), 'YYYY-MM-DD') , NULL ) , NULL ) as LAATSTE_MBAM_DTM,
DSLink2.IntuneDeviceID_Intune as INTUNE_CI_SYSTEEM_ID,
DSLink2.AZDeviceID_Azure as AZURE_CI_SYSTEEM_ID,
DSLink2.Device_OSDrive_Status_Calculated as STATUS_BSCH,
- 1 as EXPDCISTIN_ID,
IF ( DSLink2.DetectionLastReportDate_Device IS NOT NULL , IF ( CASE  WHEN ISNOTNULL('date') AND NOT ISNAN('date') THEN amount    ELSE 'date'   END , date_format(cast(DSLink2.DetectionLastReportDate_Device as date), 'YYYY-MM-DD') , NULL ) , NULL ) as LAATSTE_METING_DTM
FROM
DSLink2
WHERE trim(DSLink2.DisplayName_Intune) <> ''""")
EXP_F_SAAS_INSTALLATIES.createOrReplaceTempView("EXP_F_SAAS_INSTALLATIES")


# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES_2, Type TARGET 
# COMMAND ----------
# Component EXP_F_SAAS_INSTALLATIES_2, Type UPDATE_THEN_INSERT 
spark.sql(f"""MERGE INTO "STAGING_AREA"."EXP_F_SAAS_INSTALLATIES"
USING EXP_F_SAAS_INSTALLATIES ON ("STAGING_AREA"."EXP_F_SAAS_INSTALLATIES".SYSTEEM_NM = EXP_F_SAAS_INSTALLATIES.SYSTEEM_NM AND "STAGING_AREA"."EXP_F_SAAS_INSTALLATIES".SOFTWARE_NM = EXP_F_SAAS_INSTALLATIES.SOFTWARE_NM AND "STAGING_AREA"."EXP_F_SAAS_INSTALLATIES".USER_ID = EXP_F_SAAS_INSTALLATIES.USER_ID)
WHEN MATCHED THEN UPDATE
SET
DOMEIN_NM = EXP_F_SAAS_INSTALLATIES.DOMEIN_NM,
OS_BSCH = EXP_F_SAAS_INSTALLATIES.OS_BSCH,
VERSIE_NM = EXP_F_SAAS_INSTALLATIES.VERSIE_NM,
REGISTRATIE_DTM = EXP_F_SAAS_INSTALLATIES.REGISTRATIE_DTM,
D_BRONSYS_ID = EXP_F_SAAS_INSTALLATIES.D_BRONSYS_ID,
VERWIJDER_VLG = EXP_F_SAAS_INSTALLATIES.VERWIJDER_VLG,
SOFTWARE_TP = EXP_F_SAAS_INSTALLATIES.SOFTWARE_TP,
D_ENTITEIT_ID = EXP_F_SAAS_INSTALLATIES.D_ENTITEIT_ID,
D_PERSN_ID = EXP_F_SAAS_INSTALLATIES.D_PERSN_ID,
D_FYS_SYST_ID = EXP_F_SAAS_INSTALLATIES.D_FYS_SYST_ID,
ACTIEF_VLG = EXP_F_SAAS_INSTALLATIES.ACTIEF_VLG,
LAATSTE_MBAM_DTM = EXP_F_SAAS_INSTALLATIES.LAATSTE_MBAM_DTM,
INTUNE_CI_SYSTEEM_ID = EXP_F_SAAS_INSTALLATIES.INTUNE_CI_SYSTEEM_ID,
AZURE_CI_SYSTEEM_ID = EXP_F_SAAS_INSTALLATIES.AZURE_CI_SYSTEEM_ID,
STATUS_BSCH = EXP_F_SAAS_INSTALLATIES.STATUS_BSCH,
EXPDCISTIN_ID = EXP_F_SAAS_INSTALLATIES.EXPDCISTIN_ID,
LAATSTE_METING_DTM = EXP_F_SAAS_INSTALLATIES.LAATSTE_METING_DTM
WHEN NOT MATCHED THEN INSERT (
DOMEIN_NM,
OS_BSCH,
SYSTEEM_NM,
SOFTWARE_NM,
VERSIE_NM,
REGISTRATIE_DTM,
D_BRONSYS_ID,
VERWIJDER_VLG,
SOFTWARE_TP,
D_ENTITEIT_ID,
D_PERSN_ID,
D_FYS_SYST_ID,
ACTIEF_VLG,
USER_ID,
LAATSTE_MBAM_DTM,
INTUNE_CI_SYSTEEM_ID,
AZURE_CI_SYSTEEM_ID,
STATUS_BSCH,
EXPDCISTIN_ID,
LAATSTE_METING_DTM
)
VALUES (
EXP_F_SAAS_INSTALLATIES.DOMEIN_NM,
EXP_F_SAAS_INSTALLATIES.OS_BSCH,
EXP_F_SAAS_INSTALLATIES.SYSTEEM_NM,
EXP_F_SAAS_INSTALLATIES.SOFTWARE_NM,
EXP_F_SAAS_INSTALLATIES.VERSIE_NM,
EXP_F_SAAS_INSTALLATIES.REGISTRATIE_DTM,
EXP_F_SAAS_INSTALLATIES.D_BRONSYS_ID,
EXP_F_SAAS_INSTALLATIES.VERWIJDER_VLG,
EXP_F_SAAS_INSTALLATIES.SOFTWARE_TP,
EXP_F_SAAS_INSTALLATIES.D_ENTITEIT_ID,
EXP_F_SAAS_INSTALLATIES.D_PERSN_ID,
EXP_F_SAAS_INSTALLATIES.D_FYS_SYST_ID,
EXP_F_SAAS_INSTALLATIES.ACTIEF_VLG,
EXP_F_SAAS_INSTALLATIES.USER_ID,
EXP_F_SAAS_INSTALLATIES.LAATSTE_MBAM_DTM,
EXP_F_SAAS_INSTALLATIES.INTUNE_CI_SYSTEEM_ID,
EXP_F_SAAS_INSTALLATIES.AZURE_CI_SYSTEEM_ID,
EXP_F_SAAS_INSTALLATIES.STATUS_BSCH,
EXP_F_SAAS_INSTALLATIES.EXPDCISTIN_ID,
EXP_F_SAAS_INSTALLATIES.LAATSTE_METING_DTM
)""")
