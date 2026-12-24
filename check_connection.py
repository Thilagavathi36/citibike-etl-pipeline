from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless(True).getOrCreate()
spark.sql("SHOW SCHEMAS IN workspace").show(50, truncate=False)