# Databricks notebook source
# API Endpoints
CREDENTIALS_ENDPOINT  = "/api/2.1/unity-catalog/storage-credentials"
EXT_STORAGES_ENDPOINT = "/api/2.1/unity-catalog/external-locations"
CATALOGS_ENDPOINT     = "/api/2.1/unity-catalog/catalogs"
SCHEMAS_ENDPOINT      = "/api/2.1/unity-catalog/schemas"
TABLES_ENDPOINT       = "/api/2.1/unity-catalog/tables"
STATEMENT_ENDPOINT    = "/api/2.0/sql/statements/"
PERMISSIONS_ENDPOINT  = "/api/2.1/unity-catalog/permissions"

# COMMAND ----------

import requests, json
import logging

# COMMAND ----------

# MAGIC %md
# MAGIC #### Storage Credential
# MAGIC * put_credentials(workspace, token, sc_df): Create new storage credentials in a destination workspace
# MAGIC * update_credentials(workspace, token, sc_df): Change ownership of the credentials

# COMMAND ----------

# DBTITLE 1,put_credentials
def put_credentials(workspace, token, sc_df):
    headers = {"Authorization": f"Bearer {token}"}
    for sc in sc_df.collect():
        payload = {"name":sc["name"]}
        if sc.comment is not None:
            payload["comment"] = sc["comment"]
        if sc.read_only is not None:
            payload["read_only"] = sc["read_only"]
        if sc.comment is not None:
            payload["comment"] = sc["comment"]
        if sc.azure_managed_identity is not None:
            payload["azure_managed_identity"] = sc["azure_managed_identity"].asDict()
        if sc.azure_service_principal is not None:
            payload["azure_service_principal"] = sc["azure_service_principal"].asDict()
        if sc.skip_validation is not None:
            payload["skip_validation"] = sc["skip_validation"]
        
        response = requests.post(workspace + CREDENTIALS_ENDPOINT, headers=headers, json=payload)
        if response.status_code != 200:
            print(payload)
            if("ALREADY_EXISTS".encode() in response.content):
                print(f"WARNING: {sc.name} ALREADY EXISTS")
                continue
            return response
    return 0

# COMMAND ----------

# MAGIC %md
# MAGIC #### External Locations
# MAGIC * put_external_locations(workspace, token, el_df): Create new storage credentials in a destination workspace
# MAGIC * update_external_locations(workspace, token, el_df): Change ownership of the credentials

# COMMAND ----------

# DBTITLE 1,put_external_locations
def put_external_locations(workspace, token, el_df):
    headers = {"Authorization": f"Bearer {token}"}
    for el in el_df.collect():
        payload = {"name":el["name"]}
        if el.url is not None:
            payload["url"] = el["url"]
        if el.credential_name is not None:
            payload["credential_name"] = el["credential_name"]
        if el.read_only is not None:
            payload["read_only"] = el["read_only"]
        if el.comment is not None:
            payload["comment"] = el["comment"]
        if el.skip_validation is not None:
            payload["skip_validation"] = el["skip_validation"]
        
        response = requests.post(workspace + EXT_STORAGES_ENDPOINT, headers=headers, json=payload)
        if response.status_code != 200:
            print(payload)
            if("ALREADY_EXISTS".encode() in response.content):
                print(f"WARNING: {el.name} ALREADY EXISTS")
                continue
            return response
    return 0

# COMMAND ----------

# MAGIC %md
# MAGIC #### Catalog
# MAGIC * put_catalogs(workspace, token, catalog_df): Create new catalogs in a destination workspace
# MAGIC * update_catalogs(workspace, token, catalog_df): Change ownership of the catalogs

# COMMAND ----------

# DBTITLE 1,put_catalogs
def put_catalogs(workspace, token, catalog_df, common_root):
    headers = {"Authorization": f"Bearer {token}"}
    for catalog in catalog_df.collect():
        payload = {"name":catalog["name"]}
        if catalog.comment is not None:
            payload["comment"] = catalog["comment"]
        if catalog.properties is not None:
            payload["properties"] = json.loads(catalog["properties"].replace("{","{\"").replace("=", "\":\"").replace("}", "\"}"))
        # Future condieration point: whether metastore has the root storage account define or not
        if catalog.storage_root is not None:
            payload["storage_root"] = catalog["storage_root"]
        else: 
            payload["storage_root"] = common_root
        if catalog.share_name is not None:
            payload["share_name"] = catalog["share_name"]
        if catalog.connection_name is not None:
            payload["connection_name"] = catalog["connection_name"]
        if catalog.options is not None:
            payload["options"] = json.loads(catalog["options"].replace("{","{\"").replace("=", "\":\"").replace("}", "\"}"))
        
        response = requests.post(workspace + CATALOGS_ENDPOINT, headers=headers, json=payload)
        if response.status_code != 200:
            print(payload)
            if("ALREADY_EXISTS".encode() in response.content):
                print(f"WARNING: {catalog.name} ALREADY EXISTS")
                continue
            return response
    return 0

# COMMAND ----------

# MAGIC %md
# MAGIC #### Schemas
# MAGIC * put_schemas(workspace, token, catalog_df): Create new catalogs in a destination workspace
# MAGIC * update_schemas(workspace, token, catalog_df): Change ownership of the schemas

# COMMAND ----------

# DBTITLE 1,put_schemas
def put_schemas(workspace, token, schema_df):
    headers = {"Authorization": f"Bearer {token}"}
    for schema in schema_df.collect():
        payload = {"name":schema["name"]}
        if schema.catalog_name is not None:
            payload["catalog_name"] = schema["catalog_name"]
        if schema.comment is not None:
            payload["comment"] = schema["comment"]
        if schema.properties is not None:
            payload["properties"] = json.loads(schema["properties"].replace("{","{\"").replace("=", "\":\"").replace("}", "\"}"))
        if schema.storage_root is not None:
            payload["storage_root"] = schema["storage_root"]
        
        response = requests.post(workspace + SCHEMAS_ENDPOINT, headers=headers, json=payload)
        if response.status_code != 200:
            print(payload)
            if("ALREADY_EXISTS".encode() in response.content):
                print(f"WARNING: {schema.name} ALREADY EXISTS")
                continue
            return response
    return 0

# COMMAND ----------

# MAGIC %md
# MAGIC #### table
# MAGIC * put_tables(workspace, token, warehouse, createtab_df): Create new catalogs in a destination workspace
# MAGIC * update_create_statement(sql): Change ownership of the schemas

# COMMAND ----------

# DBTITLE 1,put_tables
import re

def update_create_statement(sql):
    # Replace CREATE TABLE and CREATE VIEW with their IF NOT EXISTS counterparts
    create_table_pattern = re.compile(r'CREATE\s+TABLE\s+', re.IGNORECASE)
    create_view_pattern = re.compile(r'CREATE\s+VIEW\s+', re.IGNORECASE)

    sql = create_table_pattern.sub(r'CREATE TABLE IF NOT EXISTS ', sql, count=1)
    sql = create_view_pattern.sub(r'CREATE VIEW IF NOT EXISTS ', sql, count=1)

    # Match TBLPROPERTIES with its content, capturing everything in between
    tbl_properties_pattern = re.compile(r"TBLPROPERTIES\s*\((.*?)\)", re.DOTALL)
    match = tbl_properties_pattern.search(sql)
    if not match:
        return sql # No TBLPROPERTIES found
    
    tbl_properties_content = match.group(1)
    #split the properties by commas
    properties = re.split(r",\s*(?![^']*'[^']*'[^']*$)", tbl_properties_content)

    # Filter out the 'delta.minReaderVersion' and 'delta.minWriterVersion' properties
    properties_to_keep = [
        prop for prop in properties
        if "'delta.minReaderVersion'" not in prop and "'delta.minWriterVersion'" not in prop
    ]
    # If no properties left, remove the whole TBLPROPERTIES section
    if not properties_to_keep:
        return tbl_properties_pattern.sub("", sql).strip()
    # Otherwise, replace the old properties string with the new one
    new_properties_str = ', '.join(properties_to_keep)
    new_tbl_properties_section = f"TBLPROPERTIES ({new_properties_str})"
    return tbl_properties_pattern.sub(new_tbl_properties_section, sql)


def put_tables(workspace, token, warehouse, createtab_df):
    headers = {"Authorization": f"Bearer {token}"}

    # Separate tables and view. Views are supposed to be created after the tables
    tables_df = createtab_df.filter(createtab_df.table_type != "VIEW")
    views_df = createtab_df.filter(createtab_df.table_type == "VIEW")
    
    # Create Tables first before creating views
    for row in tables_df.collect():
        payload = {"warehouse_id": warehouse}
        # modify the create table statement
        payload["statement"] = update_create_statement(row.createtab_stmt)      
        response = requests.post(workspace+STATEMENT_ENDPOINT, headers=headers, json=payload)
        if response.status_code != 200:
            print(payload)
            return response

    # Create Views after the tables    
    for row in views_df.collect():
        payload = {"warehouse_id": warehouse}
        # modify the create table statement
        payload["statement"] = update_create_statement(row.createtab_stmt)
        payload["catalog"] = row.view_namespace_catalog
        payload["schema"] = row.view_namespace_schema
        response = requests.post(workspace+STATEMENT_ENDPOINT, headers=headers, json=payload)
        if response.status_code != 200:
            print(payload)
            return response
    return 0


# COMMAND ----------

def update_tables(workspace, token, warehouse, table_df):
    headers = {"Authorization": f"Bearer {token}"}
    for row in table_df.collect():
        payload = {"warehouse_id": warehouse}
        payload["statement"] = f"ALTER TABLE {row.full_name} OWNER TO `{row.owner}`"
        logger.info(payload["statement"])
        response = requests.post(workspace+STATEMENT_ENDPOINT, headers=headers, json=payload)
        if response.status_code != 200:
            print(payload)
            return response
    return 0

# COMMAND ----------

# MAGIC %md
# MAGIC #### Delete resources 

# COMMAND ----------

def delete_resources(workspace, token, df, endpoint):
    headers = {"Authorization": f"Bearer {token}"}
    errors = []
    for row in df.collect():
        
        if ((endpoint == SCHEMAS_ENDPOINT) | (endpoint == TABLES_ENDPOINT)):
            url = f"{workspace}{endpoint}/{row.full_name}"
        else:
            url = f"{workspace}{endpoint}/{row.name}"

        if (endpoint == CATALOGS_ENDPOINT):
            params = {"force": True}
        else:
            params = {"force": False}

        try:
            response = requests.delete(url, headers=headers, json=params)
            if response.status_code != 200:
                error_message = f"Error deleting credentials for {row.name}: {response.status_code} - {response.text}"
                logger.error(error_message)
                errors.append(error_message)
        except requests.exceptions.RequestException as e:
            error_message = f"RequestException occurred for {row.name}: {str(e)}"
            logger.error(error_message)
            errors.append(error_message)
    if errors:
        raise Exception(f"Errors occurred during credentials deletion: {errors}")
    return 0

# COMMAND ----------

# MAGIC %md
# MAGIC #### Permissions
# MAGIC * update_owner(workspace, token, df, endpoint, owner=None):
# MAGIC * update_permissions(workspace, token, acl_df, df, type)
# MAGIC     * type: variable should be one of "storage_credential", "external_location", "catalog", "schema", or "table"

# COMMAND ----------

# DBTITLE 1,update_owner
def update_owner(workspace, token, df, endpoint, owner=None):
    headers = {"Authorization": f"Bearer {token}"}
    for row in df.collect():
        if owner is not None:
            payload = {"owner": owner}
        else:
            payload = {"owner": row["owner"]}

        if (endpoint == SCHEMAS_ENDPOINT):
            url = f"{workspace}{endpoint}/{row.full_name}"
        else:
            url = f"{workspace}{endpoint}/{row.name}"
        try:
            response = requests.patch(
                url,
                headers=headers,
                json=payload,
                timeout=10,  # Add a timeout
            )
        except requests.exceptions.RequestException as e:
            logger.error(f"Error updating catalog {row.name}: {e}")
            return e
        if response.status_code!= 200:
            print(payload)
            logger.error(f"Error updating catalog {row.name}: {response.status_code} - {response.text} ")
            return response
    return 0

# COMMAND ----------

# DBTITLE 1,update_permissions
def update_permissions(workspace, token, acl_df, df, type):
    # Map the type to the corresponding attribute name
    type_to_attr = {
        "storage_credential": "storage_credential_name",
        "external_location": "external_location_name",
        "catalog": "catalog_name",
        "schema": "schema_name",
        "table": "table_name"
    }

    if (type == "storage_credential"):
        condition = [acl_df.storage_credential_name == df.name]
    elif (type == "external_location"):
        condition = [acl_df.external_location_name == df.name]
    elif (type == "catalog"):
        condition = [acl_df.catalog_name == df.name]
    elif (type == "schema"):
        condition = [acl_df.catalog_name == df.catalog_name, acl_df.schema_name == df.name]
    elif (type == "table"):
        condition = [acl_df.table_catalog == df.catalog_name, acl_df.table_schema == df.schema_name, acl_df.table_name == df.name]
    else:
        raise ValueError(f"Unsupported type: {type}")

    # Join the ACL and target dataframes based on the condition
    filtered_acl_df = acl_df.join(df, condition, "inner")

    # Set up the headers for the request
    headers = {"Authorization": f"Bearer {token}"}

    # Determine the attribute name based on the type
    attribute_name = type_to_attr[type]

    # Iterate through the rows in the joined DataFrame
    for row in filtered_acl_df.collect():
        # Access the attribute based on the type dynamically
        if (type == "schema"):
            identifier = f"{row.catalog_name}.{row.schema_name}"
        elif (type == "table"):
            identifier = f"{row.full_name}"
        else:
            identifier = getattr(row, attribute_name)

        # Set up the payload for the request
        payload = {
            "changes": [
                {
                  "principal": row.grantee,
                  "add": [row.privilege_type]
                }
            ]
        }
        # Create view is deprecated, but may exist in older versions of UC 
        if (row.privilege_type == "CREATE_VIEW"):
            continue
        # Use the parents privilege
        if (row.inherited_from is not None):
            continue

        try:
            # Send the patch request
            response = requests.patch(f"{workspace}{PERMISSIONS_ENDPOINT}/{type}/{identifier}", headers=headers, json=payload)
            response.raise_for_status()
        except requests.HTTPError as e:
            return f"Error occurred: {e.response.text}, Payload: {payload}, URL: {type}/{identifier}"
    return 0