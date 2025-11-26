dbutils.widgets.text(name = 'psGlobal', defaultValue = '')
dbutils.jobs.taskValues.set(key = 'psGlobal', value = dbutils.widgets.get("psGlobal"))


dbutils.widgets.text(name = 'ps_Target', defaultValue = '')
dbutils.jobs.taskValues.set(key = 'ps_Target', value = dbutils.widgets.get("ps_Target"))

