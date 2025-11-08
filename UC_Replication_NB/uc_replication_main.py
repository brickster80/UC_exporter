# Databricks notebook source
# MAGIC %md
# MAGIC ## UC Replication 
# MAGIC #### High level steps
# MAGIC 1.  Configuration notebook with the parameters
# MAGIC 2.  Exporter notebook which defines export/get functions
# MAGIC 3.  Run the functions with the parameters
# MAGIC     * Get storage credentials
# MAGIC     * Get External locations
# MAGIC     * Get catalogs
# MAGIC     * Get schemas
# MAGIC     * Get tables
# MAGIC     * Get CREATE TABLE statements
# MAGIC     * Get the permissions of each objects from information schema
# MAGIC 4.  Importer notebook to defines import/put functions
# MAGIC 5. Run the import functions with the parameters
# MAGIC     * Put storage credentials
# MAGIC     * Put external locations
# MAGIC     * Put catalogs
# MAGIC     * Put schemas
# MAGIC     * Put tables
# MAGIC     * Put permissions
# MAGIC     * Update ownership
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### Requirements
# MAGIC * This notebook has to run from the workspace assigned with the source metastore
# MAGIC * User has to be a metastore admin of both metastores
# MAGIC * One of the following is required:
# MAGIC   * "USE CATALOG", "USE SCHEMA", "SELECT TABLE" permissions on all tables
# MAGIC   * "ALL PRIVILEGES" on all catalogs
# MAGIC * The SQL warehouse (defined in config notebook) must be running at the destination workspace when you run this notebook
# MAGIC
# MAGIC #### Limitations
# MAGIC * Volumes, Connections, Shares are skipped 
# MAGIC   * Skips catalogs with "provider name" and "connection name"
# MAGIC * Managed tables are not currently covered
# MAGIC   * Only tables with type "EXTERNAL" and "VIEW" will be migrated

# COMMAND ----------

# MAGIC %md
# MAGIC #### Configurations

# COMMAND ----------

# DBTITLE 1,Configurations
# MAGIC %run
# MAGIC ./uc_replication_configs

# COMMAND ----------

# MAGIC %md
# MAGIC #### Exporter

# COMMAND ----------

# DBTITLE 1,run exporter notebook
# MAGIC %run ./uc_replication_exporter

# COMMAND ----------

# DBTITLE 1,call functions with rest APIs
# Rest API calls
sc_df = get_credentials(SRC_WORKSPACE, SRC_TOKEN)
el_df = get_external_locations(SRC_WORKSPACE, SRC_TOKEN)
catalog_df = get_catalogs(SRC_WORKSPACE, SRC_TOKEN)
schema_df = get_schemas(SRC_WORKSPACE, SRC_TOKEN, catalog_df)
table_df = get_tables(SRC_WORKSPACE, SRC_TOKEN, schema_df)

# COMMAND ----------

display(table_df)

# COMMAND ----------

# DBTITLE 1,call functions with SQL
## SQL commands

# create table statements
createtab_df = get_all_createtab_stmt(table_df)

# permissions
sc_acl_df = get_sc_permissions()
el_acl_df = get_el_permissions()
catalog_acl_df = get_catalog_permissions()
schema_acl_df = get_schema_permissions()
table_acl_df = get_table_permissions()

# COMMAND ----------

# DBTITLE 1,display resources to export
display(sc_df)
display(el_df)
display(catalog_df)
display(schema_df)
display(table_df)

# COMMAND ----------

# DBTITLE 1,display create table statements
display(createtab_df)

# COMMAND ----------

# DBTITLE 1,display permissions to export
display(sc_acl_df)
display(el_acl_df)
display(catalog_acl_df)
display(schema_acl_df)
display(table_acl_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Importer

# COMMAND ----------

# DBTITLE 1,run importer notebook
# MAGIC %run ./uc_replication_importer

# COMMAND ----------

# DBTITLE 1,put storage credentials
res = put_credentials(DST_WORKSPACE, DST_TOKEN, sc_df)
if (res == 0):
    logger.info("Credentials created successfully")
else:
    logger.error(f"Error: {res.content}")

# COMMAND ----------

# DBTITLE 1,put external locations
res = put_external_locations(DST_WORKSPACE, DST_TOKEN, el_df)
if (res == 0):
    print("External Locations created successfully")
else:
   print(f"Error: {res.content}")

# COMMAND ----------

# DBTITLE 1,put catalogs
res = put_catalogs(DST_WORKSPACE, DST_TOKEN, catalog_df, CATALOG_STORAGE_ROOT)
if (res == 0):
    print("Catalogs created successfully")
else:
    print(f"Error: {res.content}")

# COMMAND ----------

# DBTITLE 1,put schemas
res = put_schemas(DST_WORKSPACE, DST_TOKEN, schema_df)
if (res == 0):
    print("Schemas created successfully")
else:
    print(f"Error: {res.content}")

# COMMAND ----------

# DBTITLE 1,put tables
res = put_tables(DST_WORKSPACE, DST_TOKEN, DST_CLUSTER_ENDPOINT, createtab_df)
if (res == 0):
    print("tables/views created successfully")
else:
    print(f"Error: {res.content}")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Permissions

# COMMAND ----------

# DBTITLE 1,Update permissions
# Storage credential permission update
res = update_permissions(DST_WORKSPACE, DST_TOKEN, sc_acl_df, sc_df, "storage_credential")
if (res == 0):
    print("storage credential permission updated successfully")
else:
    print(res)

# external location permission update
res = update_permissions(DST_WORKSPACE, DST_TOKEN, el_acl_df, el_df, "external_location")
if (res == 0):
    print("External Locations updated successfully")
else:
    print(res)

# catalog permission update
res = update_permissions(DST_WORKSPACE, DST_TOKEN, catalog_acl_df, catalog_df, "catalog")
if (res == 0):
    print("catalog permissions updated successfully")
else:
    print(res)

# schema permission update
res = update_permissions(DST_WORKSPACE, DST_TOKEN, schema_acl_df, schema_df, "schema")
if (res == 0):
    print("schema permissions updated successfully")
else:
    print(res)

# table permission update
res = update_permissions(DST_WORKSPACE, DST_TOKEN, table_acl_df, table_df, "table")
if (res == 0):
    print("table permissions updated successfully")
else:
    print(res)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Update the resource ownership

# COMMAND ----------

# Update ownership of the resources created

# Storage credentials
res = update_owner(DST_WORKSPACE, DST_TOKEN, sc_df, CREDENTIALS_ENDPOINT)
# Check if the result indicates a successful update
if res == 0:
    print("Update on credentials were successful")
else:
    # If result is not 0, it may be an error object or response object
    if isinstance(res, Exception):
        # Handle the exception
        print(f"An error occurred: {res}")
    elif isinstance(res, requests.Response):
        # Inspect the response object and handle specific status codes
        print(f"API returned a non-successful status code: {res.status_code}")
        print(f"Response content: {res.text}")

res = update_owner(DST_WORKSPACE, DST_TOKEN, el_df, EXT_STORAGES_ENDPOINT)
# Check if the result indicates a successful update
if res == 0:
    print("Update on external storages were successful")
else:
    # If result is not 0, it may be an error object or response object
    if isinstance(res, Exception):
        # Handle the exception
        print(f"An error occurred: {res}")
    elif isinstance(res, requests.Response):
        # Inspect the response object and handle specific status codes
        print(f"API returned a non-successful status code: {res.status_code}")
        print(f"Response content: {res.text}")

res = update_owner(DST_WORKSPACE, DST_TOKEN, catalog_df, CATALOGS_ENDPOINT)
# Check if the result indicates a successful update
if res == 0:
    print("Update on catalogs were successful")
else:
    # If result is not 0, it may be an error object or response object
    if isinstance(res, Exception):
        # Handle the exception
        print(f"An error occurred: {res}")
    elif isinstance(res, requests.Response):
        # Inspect the response object and handle specific status codes
        print(f"API returned a non-successful status code: {res.status_code}")
        print(f"Response content: {res.text}")

res = update_owner(DST_WORKSPACE, DST_TOKEN, schema_df, SCHEMAS_ENDPOINT)
# Check if the result indicates a successful update
if res == 0:
    print("Update on schemas were successful")
else:
    # If result is not 0, it may be an error object or response object
    if isinstance(res, Exception):
        # Handle the exception
        print(f"An error occurred: {res}")
    elif isinstance(res, requests.Response):
        # Inspect the response object and handle specific status codes
        print(f"API returned a non-successful status code: {res.status_code}")
        print(f"Response content: {res.text}")

res = update_tables(DST_WORKSPACE, DST_TOKEN, DST_CLUSTER_ENDPOINT, table_df)
if (res == 0):
    print("Table owners updated successfully")
else:
    print(f"Error: {res.content}")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Validation

# COMMAND ----------

# Rest API calls
new_sc_df = get_credentials(DST_WORKSPACE, DST_TOKEN)
new_el_df = get_external_locations(DST_WORKSPACE, DST_TOKEN)
new_catalog_df = get_catalogs(DST_WORKSPACE, DST_TOKEN)
new_schema_df = get_schemas(DST_WORKSPACE, DST_TOKEN, new_catalog_df)
new_table_df = get_tables(DST_WORKSPACE, DST_TOKEN, new_schema_df)

# COMMAND ----------

# DBTITLE 1,validate storage credentials
display(sc_df)
display(new_sc_df)

# COMMAND ----------

# DBTITLE 1,validate external locations
display(el_df)
display(new_el_df)

# COMMAND ----------

# DBTITLE 1,validate catalogs
display(catalog_df)
display(new_catalog_df)

# COMMAND ----------

# DBTITLE 1,validate schemas
display(schema_df)
display(new_schema_df)

# COMMAND ----------

# DBTITLE 1,validate tables
display(table_df)
display(new_table_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Clean up 
# MAGIC * Remove catalogs, external locations, and storage credentials created in DEST workspace

# COMMAND ----------

########
## This command will stop from running the cells below.
## Comment out this code to delete the resources
########
dbutils.notebook.exit("Stop running cells below - Only for clean up the previous runs")

# COMMAND ----------

raise Exception("Stop running the cells below")

# COMMAND ----------

# 1. Change ownership back to myself
#      - Catalogs
#      - external locations
#      - storage credentials
# 2. Remove Catalogs
# 3. Remove External locations
# 4. Remove Storage credentials

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Change ownership back to the current user

# COMMAND ----------

# DBTITLE 1,current user
current_user = spark.sql("select current_user()").collect()[0]["current_user()"]

# COMMAND ----------

# DBTITLE 1,storage credentials
def delete_perm_sc():
    # Storage credentials
    res = update_owner(DST_WORKSPACE, DST_TOKEN, sc_df, CREDENTIALS_ENDPOINT, current_user)
    # Check if the result indicates a successful update
    if res == 0:
        logger.info("Update storage credential ownership was successful")
    else:
        # If result is not 0, it may be an error object or response object
        if isinstance(res, Exception):
            # Handle the exception
            logger.error(f"An error occurred: {res}")
        elif isinstance(res, requests.Response):
            # Inspect the response object and handle specific status codes
            logger.error(f"API returned a non-successful status code: {res.status_code}")
            logger.error(f"Response content: {res.text}")

# COMMAND ----------

# DBTITLE 1,external location
def delete_perm_el():
    res = update_owner(DST_WORKSPACE, DST_TOKEN, el_df, EXT_STORAGES_ENDPOINT, current_user)
    # Check if the result indicates a successful update
    if res == 0:
        logger.info("Update external location ownership was successful")
    else:
        # If result is not 0, it may be an error object or response object
        if isinstance(res, Exception):
            # Handle the exception
            logger.error(f"An error occurred: {res}")
        elif isinstance(res, requests.Response):
            # Inspect the response object and handle specific status codes
            logger.error(f"API returned a non-successful status code: {res.status_code}")
            logger.error(f"Response content: {res.text}")

# COMMAND ----------

# DBTITLE 1,catalog
def delete_perm_catalog():
    res = update_owner(DST_WORKSPACE, DST_TOKEN, catalog_df, CATALOGS_ENDPOINT, current_user)
    # Check if the result indicates a successful update
    if res == 0:
        logger.info("Update catalog permission was successful")
    else:
        # If result is not 0, it may be an error object or response object
        if isinstance(res, Exception):
            # Handle the exception
            logger.error(f"An error occurred: {res}")
        elif isinstance(res, requests.Response):
            # Inspect the response object and handle specific status codes
            logger.error(f"API returned a non-successful status code: {res.status_code}")
            logger.error(f"Response content: {res.text}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Delete resources

# COMMAND ----------

# DBTITLE 1,delete resources
def delete_all():
    delete_perm_sc()
    delete_perm_el()
    delete_perm_catalog()
    try:
        result = delete_resources(DST_WORKSPACE, DST_TOKEN, catalog_df, CATALOGS_ENDPOINT)
        if result == 0:
            logger.info("All catalogs deleted successfully.")
    except Exception as e:
        logger.error(f"An error occurred: {e}")

    try:
        result = delete_resources(DST_WORKSPACE, DST_TOKEN, el_df, EXT_STORAGES_ENDPOINT)
        if result == 0:
            logger.info("All external locations deleted successfully.")
    except Exception as e:
        logger.error(f"An error occurred: {e}")

    try:
        result = delete_resources(DST_WORKSPACE, DST_TOKEN, sc_df, CREDENTIALS_ENDPOINT)
        if result == 0:
            logger.info("All credentials deleted successfully.")
    except Exception as e:
        logger.error(f"An error occurred: {e}")

# COMMAND ----------

# Execute the cleanup functions
#delete_all()