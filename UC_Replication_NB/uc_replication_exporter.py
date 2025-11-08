# Databricks notebook source
# API Endpoints
LIST_CREDENTIALS  = "/api/2.1/unity-catalog/storage-credentials"
LIST_EXT_STORAGES = "/api/2.1/unity-catalog/external-locations"
LIST_CATALOGS     = "/api/2.1/unity-catalog/catalogs"
LIST_SCHEMAS      = "/api/2.1/unity-catalog/schemas"
LIST_TABLES       = "/api/2.1/unity-catalog/tables"

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, BooleanType, MapType
import requests, json
from pyspark.sql.functions import col, concat, lit
import pyspark.sql.functions as F
import logging

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Storage Credentials
# MAGIC * get_credentials(workspace, token)

# COMMAND ----------

# DBTITLE 1,All Credentials
def get_credentials(workspace, token):
    # schema for storage credential
    # select only ones needed to create a new one when export
    sc_schema = StructType([
    StructField("name", StringType(), True),
    StructField("comment", StringType(), True),
    StructField("read_only", BooleanType(), True),
    StructField("azure_managed_identity", StructType([
        StructField("access_connector_id", StringType(), True),
        StructField("managed_identity_id", StringType(), True)
    ]), True),
    StructField("azure_service_principal", StructType([
        StructField("directory_id", StringType(), True),
        StructField("application_id", StringType(), True),
        StructField("client_secret", StringType(), True)
    ]), True),
    StructField("skip_validation", BooleanType(), True),
    StructField("owner", StringType(), True)
    ])

    # Call Rest API
    headers = {"Authorization": f"Bearer {token}"}
    url = workspace + LIST_CREDENTIALS
    response = requests.get(url, headers=headers)

    if response.status_code == 200:
        data = response.json()
        return spark.createDataFrame(data["storage_credentials"], schema=sc_schema)
    else:
        print(f"Error: {response.status_code} - {response.reason}")
        return None

# COMMAND ----------

# MAGIC %md
# MAGIC ##### External Locations
# MAGIC * get_external_locations(workspace, token)

# COMMAND ----------

# DBTITLE 1,All External Locations
def get_external_locations(workspace, token):
    # schema for external storage
    # select only ones needed to create a new one when export
    el_schema = StructType([
    StructField("name", StringType(), False),
    StructField("url", StringType(), False),
    StructField("credential_name", StringType(), False),
    StructField("read_only", BooleanType(), True),
    StructField("comment", StringType(), True),
    StructField("skip_validation", BooleanType(), True),
    StructField("owner", StringType(), True)
    ])

    # Call Rest API
    headers = {"Authorization": f"Bearer {token}"}
    url = workspace + LIST_EXT_STORAGES
    response = requests.get(url, headers=headers)

    if response.status_code == 200:
        data = response.json()
        return spark.createDataFrame(data["external_locations"], schema=el_schema)
    else:
        print(f"Error: {response.status_code} - {response.reason}")
        return None

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Catalogs
# MAGIC * get_catalogs(workspace, token)
# MAGIC

# COMMAND ----------

# DBTITLE 1,All Catalogs
import pyspark.sql.functions as F

def get_catalogs(workspace, token):
    catalog_schema = StructType([
        StructField("name", StringType(), True),
        StructField("comment", StringType(), True),
        StructField("properties", StringType(), True),
        StructField("storage_root", StringType(), True),
        StructField("provider_name", StringType(), True),
        StructField("share_name", StringType(), True),
        StructField("connection_name", StringType(), True),
        StructField("options", StringType(), True),
        StructField("owner", StringType(), True)
    ])
    # Call Rest API
    headers = {"Authorization": f"Bearer {token}"}
    url = workspace + LIST_CATALOGS
    response = requests.get(url, headers=headers)

    if response.status_code == 200:
        data = response.json()
        catalog_df = spark.createDataFrame(data["catalogs"], schema=catalog_schema)
        # Drop rows that aren't needed
        #     - "system"  catalog
        #     - "__databricks_internal"
        #     - with provider_name
        #     - with connection_name
        catalog_df = catalog_df.filter(catalog_df.name != "system")
        catalog_df = catalog_df.filter(catalog_df.name != "__databricks_internal")
        catalog_df = catalog_df.filter(catalog_df.provider_name.isNull())
        catalog_df = catalog_df.filter(catalog_df.connection_name.isNull())
        
        return catalog_df
    else:
        print(f"Error: {response.status_code} - {response.reason}")
        return None

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Schemas
# MAGIC * get_schemas(workspace, token, catalog_name, max_results=1000)
# MAGIC * get_schemas(workspace, token, catalog_df)

# COMMAND ----------

# DBTITLE 1,All Schemas
schema_schema = StructType([
    StructField("name", StringType(), True),
    StructField("catalog_name", StringType(), True),
    StructField("comment", StringType(), True),
    StructField("properties", StringType(), True),
    StructField("storage_root", StringType(), True),
    StructField("full_name", StringType(), True),
    StructField("owner", StringType(), True)
])

def get_schemas_for_catalog(workspace, token, catalog_name, max_results=1000):   
    headers = {"Authorization": f"Bearer {token}"}
    params = {
        "catalog_name": catalog_name,
        "max_results": max_results,
        "page_token": None
    }
    # schemas for the catalog
    combined_schema_df = spark.createDataFrame([], schema=schema_schema)

    while True:
        response = requests.get(workspace + LIST_SCHEMAS, headers=headers, params=params)
        if response.status_code == 200:
            data = response.json()
            schema_df = spark.createDataFrame(data["schemas"], schema=schema_schema)
            combined_schema_df = combined_schema_df.union(schema_df)
            if "next_page_token" in data:
                params["page_token"] = data["next_page_token"]
            else:
                break
        else:
            print(f"Error: {response.status_code} - {response.reason}")
            print("Issue found on catalog:" + catalog_name)
            return None      
    return combined_schema_df.filter(F.col("name") != "information_schema")

def get_schemas(workspace, token, catalog_df):
    # Initialize variables
    all_schema_df = spark.createDataFrame([],schema=schema_schema)

    for catalog in catalog_df.collect(): 
        schema_df = get_schemas_for_catalog(workspace, token, catalog["name"])
        all_schema_df = all_schema_df.union(schema_df)
    
    return all_schema_df

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Tables and views
# MAGIC
# MAGIC * get_tables(workspace, token, schema_df, max_results=1000, page_token=None)
# MAGIC * get_all_createtab_stmt(table_df)

# COMMAND ----------

# Schema to read from the get table REST API
table_schema = StructType([
    StructField("name", StringType(), False),
    StructField("catalog_name", StringType(), False),
    StructField("schema_name", StringType(), False),
    StructField("table_type", StringType(), False),
    StructField("full_name", StringType(), False),
    StructField("owner", StringType(), False),
    StructField("properties", MapType(StringType(), StringType()), True)
])

# Schema with extracted view's namespace from the properties
table_view_schema = StructType([
    StructField("name", StringType(), False),
    StructField("catalog_name", StringType(), False),
    StructField("schema_name", StringType(), False),
    StructField("table_type", StringType(), False),
    StructField("full_name", StringType(), False),
    StructField("owner", StringType(), False),
    StructField("view_namespace_catalog", StringType(), True),
    StructField("view_namespace_schema", StringType(), True)
])
def get_tables(workspace, token, schema_df, max_results=1000, page_token=None):   
    headers = {"Authorization": f"Bearer {token}"}
    # schemas for the catalog
    all_table_df = spark.createDataFrame([], schema=table_view_schema)
        
    for row in schema_df.collect():
        while True:
            params = {
                "catalog_name": row.catalog_name,
                "schema_name": row.name,
                "max_results": max_results,
                "page_token": page_token
            }
            response = requests.get(workspace + LIST_TABLES, headers=headers, params=params)
            if response.status_code == 200:
                data = response.json()             
                if "tables" in data:
                    table_df = spark.createDataFrame(data["tables"], schema=table_schema)
                    table_df = table_df.select("name", "catalog_name", "schema_name", "table_type", "full_name", "owner", \
                        col("properties")["view.catalogAndNamespace.part.0"].alias("view_namepsace_catalog"), col("properties")["view.catalogAndNamespace.part.1"].alias("view_namespace_schema"))
                    all_table_df = all_table_df.union(table_df)
                    if "next_page_token" in data:
                        params["page_token"] = data["next_page_token"]
                    else:
                        break
                else:
                    break
            else:
                print(f"Error: {response.status_code} - {response.reason}")
                print(f"Issue found on catalog: {row.catalog_name}.{row.name}")
                return None
    return all_table_df.filter((all_table_df["table_type"] == "EXTERNAL") | (all_table_df["table_type"] == "VIEW"))

# COMMAND ----------

from pyspark.sql.functions import lit

createtab_schema = StructType([
  StructField("createtab_stmt", StringType(), True),
  StructField("table_name", StringType(), True),
  StructField("table_type", StringType(), True),
  StructField("view_namespace_catalog", StringType(), True),
  StructField("view_namespace_schema", StringType(), True)
])

# get a create table statements for a single table
def get_createtab_stmt(catalog, schema, table):
  try:
    df = spark.sql(f"show create table {catalog}.{schema}.{table}")
    return df
  except Exception as e:
    logger.error(e)
    print(f"Error in {catalog}.{schema}.{table}")
    return ''

# get all create table statements
def get_all_createtab_stmt(table_df):
  createtab_df = spark.createDataFrame([],schema=createtab_schema)
  for table in table_df.collect():
    df = get_createtab_stmt(table["catalog_name"], table["schema_name"], table["name"]) \
    .withColumn("table_name", lit(f"{table['catalog_name']}.{table['schema_name']}.{table['name']}")) \
    .withColumn("table_type", lit(table["table_type"])) \
    .withColumn("view_namespace_catalog", lit(table["view_namespace_catalog"])) \
    .withColumn("view_namespace_schema", lit(table["view_namespace_schema"]))
    createtab_df = createtab_df.union(df)
  return createtab_df

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Permissions
# MAGIC * get_sc_permissions()
# MAGIC * get_el_permissions()
# MAGIC * get_catalog_permissions()
# MAGIC * get_schema_permissions()
# MAGIC * get_table_permissions()

# COMMAND ----------

def get_sc_permissions():
    return spark.sql("select * from system.information_schema.storage_credential_privileges")

def get_el_permissions():
    return spark.sql("select * from system.information_schema.external_location_privileges")

def get_catalog_permissions():
    return spark.sql("select * from system.information_schema.catalog_privileges")

def get_schema_permissions():
    return spark.sql("select * from system.information_schema.schema_privileges")

def get_table_permissions():
    return spark.sql("select * from system.information_schema.table_privileges")  