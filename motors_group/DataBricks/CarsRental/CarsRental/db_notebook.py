# Databricks notebook source
# MAGIC %md
# MAGIC # Create Catalog
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create catalog cars_catalog
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create schema cars_catalog.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC create schema cars_catalog.gold;