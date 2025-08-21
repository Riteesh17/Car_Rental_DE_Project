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
select distinct(Dealer_ID) as Dealer_ID, DealerName
from parquet.`abfss://silver@carsrentalacc.dfs.core.windows.net/carsales`
""")

# COMMAND ----------

# MAGIC %md
# MAGIC #Dim_model sink initial and incremetal

# COMMAND ----------

if spark.catalog.tableExists('cars_catalog.gold.dim_dealer'):
    df_sink = spark.sql("""
    select dim_dealer_key,Dealer_ID,DealerName
    from cars_catalog.gold.dim_dealer
    """)
else:
    df_sink = spark.sql("""
    select 1 as dim_dealer_key,Dealer_ID,DealerName
    from parquet.`abfss://silver@carsrentalacc.dfs.core.windows.net/carsales`
    where 1=0
    """)


# COMMAND ----------

df_sink.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #flitering new records and old records

# COMMAND ----------

df_filter = df_src.join(df_sink, df_src['Dealer_ID'] == df_sink['Dealer_ID'], 'left') \
    .select(df_src['Dealer_ID'], df_src['DealerName'], df_sink['dim_dealer_key'])

# COMMAND ----------

# MAGIC %md
# MAGIC #df_filter_old

# COMMAND ----------

df_filter_old=df_filter.filter(col('dim_dealer_key').isNotNull())


# COMMAND ----------

# MAGIC %md
# MAGIC #df_filter_new

# COMMAND ----------

df_filter_new=df_filter.filter(df_filter['dim_dealer_key'].isNull()).select(df_filter['Dealer_ID'],df_filter['DealerName'])

# COMMAND ----------

# MAGIC %md
# MAGIC #create surrogate key

# COMMAND ----------

if incremental_flag=='0':
    max_value =1
else:
    max_value_df = spark.sql("select max(dim_dealer_key) from cars_catalog.gold.dim_dealer")
    max_value = max_value_df.collect()[0][0]+1

# COMMAND ----------

# MAGIC %md
# MAGIC #create surrogate key column and add the max surrogate key

# COMMAND ----------

df_filter_new = df_filter_new.withColumn('dim_dealer_key',max_value+monotonically_increasing_id())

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

if spark.catalog.tableExists('cars_catalog.gold.dim_dealer'):
    delta_tbl=DeltaTable.forPath(spark,'abfss://gold@carsrentalacc.dfs.core.windows.net/dim_dealer')
    delta_tbl.alias("trg").merge(df_final.alias("src"),"trg.dim_dealer_key=src.dim_dealer_key")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()
else:
    df_final.write.format("delta")\
        .mode('overwrite')\
        .option("path","abfss://gold@carsrentalacc.dfs.core.windows.net/dim_dealer")\
        .saveAsTable("cars_catalog.gold.dim_dealer")

# COMMAND ----------

df_final.display()

# COMMAND ----------

# MAGIC %md
# MAGIC