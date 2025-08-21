# Databricks notebook source
# MAGIC %md
# MAGIC Create Flag Parameter

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

dbutils.widgets.text('incremental_flag','0')

# COMMAND ----------

incremental_flag = dbutils.widgets.get('incremental_flag')
print(incremental_flag)

# COMMAND ----------

# MAGIC %md
# MAGIC Creating Dimensions Models

# COMMAND ----------

df_src = spark.sql("""
select distinct(Branch_ID) as Branch_ID, BranchName
from parquet.`abfss://silver@carsrentalacc.dfs.core.windows.net/carsales`
""")

# COMMAND ----------

# MAGIC %md
# MAGIC #Dim_model sink initial and incremetal

# COMMAND ----------

if spark.catalog.tableExists('cars_catalog.gold.dim_branch'):
    df_sink = spark.sql("""
    select dim_branch_key,Branch_ID,BranchName
    from cars_catalog.gold.dim_branch
    """)
else:
    df_sink = spark.sql("""
    select 1 as dim_branch_key,Branch_ID,BranchName
    from parquet.`abfss://silver@carsrentalacc.dfs.core.windows.net/carsales`
    where 1=0
    """)


# COMMAND ----------

# MAGIC %md
# MAGIC #flitering new records and old records

# COMMAND ----------

df_filter = df_src.join(df_sink, df_src['Branch_ID'] == df_sink['Branch_ID'], 'left') \
    .select(df_src['Branch_ID'], df_src['BranchName'], df_sink['dim_branch_key'])

# COMMAND ----------

# MAGIC %md
# MAGIC #df_filter_old

# COMMAND ----------

df_filter_old=df_filter.filter(col('dim_branch_key').isNotNull())


# COMMAND ----------

# MAGIC %md
# MAGIC #df_filter_new

# COMMAND ----------

df_filter_new=df_filter.filter(df_filter['dim_branch_key'].isNull()).select(df_filter['Branch_ID'],df_filter['BranchName'])

# COMMAND ----------

# MAGIC %md
# MAGIC #create surrogate key

# COMMAND ----------

if incremental_flag=='0':
    max_value =1
else:
    max_value_df = spark.sql("select max(dim_branch_key) from cars_catalog.gold.dim_branch")
    max_value = max_value_df.collect()[0][0]+1

# COMMAND ----------

# MAGIC %md
# MAGIC #create surrogate key column and add the max surrogate key

# COMMAND ----------

df_filter_new = df_filter_new.withColumn('dim_branch_key',max_value+monotonically_increasing_id())

# COMMAND ----------

df_filter_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #create final df old+new

# COMMAND ----------

df_final = df_filter_new.union(df_filter_old)
df_final.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #scd type-1 upsert

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

if spark.catalog.tableExists('cars_catalog.gold.dim_branch'):
    delta_tbl=DeltaTable.forPath(spark,'abfss://gold@carsrentalacc.dfs.core.windows.net/dim_branch')
    delta_tbl.alias("trg").merge(df_final.alias("src"),"trg.dim_branch_key=src.dim_branch_key")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()
else:
    df_final.write.format("delta")\
        .mode('overwrite')\
        .option("path","abfss://gold@carsrentalacc.dfs.core.windows.net/dim_branch")\
        .saveAsTable("cars_catalog.gold.dim_branch")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.dim_branch