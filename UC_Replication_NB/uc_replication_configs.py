# Databricks notebook source
# MAGIC %md
# MAGIC ##### Exporter configs 
# MAGIC * SRC_WORKSPACE
# MAGIC * SRC_TOKEN

# COMMAND ----------

SRC_WORKSPACE = "https://adb-xxxxx.xx.azuredatabricks.net"

# PAT Token
SRC_TOKEN = "dapidxxxxxxxxxxxxx"

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Importer configs (Destination workspace)
# MAGIC * DST_WORKSPACE
# MAGIC * DST_TOKEN
# MAGIC * DST_CLUSTER_ENDPOINT 
# MAGIC * CATALOG_STORAGE_ROOT

# COMMAND ----------

DST_WORKSPACE = "https://adb-xxxxxxxx.xx.azuredatabricks.net"
DST_TOKEN = "dapixxxxxxxxx"

# SQL warehouse ID
DST_CLUSTER_ENDPOINT = "<SQL WAREHOUSE ID>"  #eg: "fb764d42cc811b80"

# Common Storage root for the catalogs that were originally managed by the metastore storage root
# This location has to be added as an external location
CATALOG_STORAGE_ROOT = "abfss://<CONTAINER>@<STORAGE_ACCOUNT>.dfs.core.windows.net/<PATH>"

# COMMAND ----------

import logging

# Set up logging
logging.basicConfig(level=logging.ERROR)
logger = logging.getLogger(__name__)