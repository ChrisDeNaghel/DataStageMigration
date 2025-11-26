# Populating variable V_D_BRONSYS_ID
df = spark.sql("SELECT LOOKUP_V_D_BRONSYS_ID.UserStatus");
data = df.collect()
val = data[0][0]
dbutils.jobs.taskValues.set(key = 'V_D_BRONSYS_ID', value = val)
