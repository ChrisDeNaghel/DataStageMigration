# Populating variable v_job_nm
df = spark.sql("SELECT DS_JOBSTREAM_NAME");
data = df.collect()
val = data[0][0]
dbutils.jobs.taskValues.set(key = 'v_job_nm', value = val)

# Populating variable v_run_id
df = spark.sql("SELECT DS_RUN_ID");
data = df.collect()
val = data[0][0]
dbutils.jobs.taskValues.set(key = 'v_run_id', value = val)
