# Databricks notebook source
# MAGIC %md
# MAGIC # Entropy Data: Unity Catalog asset sync
# MAGIC
# MAGIC Reads catalogs, schemas, tables and views from Unity Catalog and writes them to Entropy Data as assets.
# MAGIC The notebook only makes outbound calls, so the workspace needs no inbound network opening.
# MAGIC
# MAGIC Source and documentation: https://github.com/entropy-data/entropy-data-databricks-asset-sync-notebook
# MAGIC
# MAGIC ## Minimum requirements
# MAGIC
# MAGIC **Databricks**
# MAGIC - A workspace with Unity Catalog.
# MAGIC - Compute: serverless (tested), or a cluster with Python and the packages `databricks-sdk`, `requests` and `pyyaml`. No library has to be installed on serverless.
# MAGIC - The identity that runs the notebook (your user, or the job's *Run as* service principal) needs:
# MAGIC   - `BROWSE` on the catalogs to synchronize, or `USE CATALOG` and `USE SCHEMA`. Only what this identity can see is synchronized.
# MAGIC   - `READ` on the secret scope that holds the API key.
# MAGIC   - Optional, for tags: read access to `system.information_schema.table_tags` and `column_tags`. Without it, assets are written without tags and the run says so.
# MAGIC
# MAGIC **Entropy Data**
# MAGIC - An organization-scoped API key with the permissions `ASSET_ADD` and `ASSET_EDIT`, and `ASSET_DELETE` for deletions. Without `ASSET_DELETE`, set *Delete assets whose table is gone* to false.
# MAGIC - The key stored as a Databricks secret: `databricks secrets create-scope entropy-data`, then `databricks secrets put-secret entropy-data api-key`.
# MAGIC   For a first test, the key can instead be entered in the parameter *API key*. A parameter value is stored with the notebook and visible to everyone who can open it, so use the secret for anything that is scheduled or shared.
# MAGIC - Optional: the ID of a team as *Owner* of new assets.
# MAGIC - Optional, for lineage: `DATAPRODUCT_EDIT` on the API key, and `SELECT` on `system.access.table_lineage` and `system.access.column_lineage`. See the lineage section below.
# MAGIC
# MAGIC ## Networking
# MAGIC
# MAGIC The notebook opens connections, it accepts none. No inbound rule, IP access list entry or Private Link to the workspace is needed for Entropy Data.
# MAGIC
# MAGIC - **Outbound:** HTTPS (port 443) from the compute that runs the notebook to the Entropy Data host set below.
# MAGIC - **Serverless compute:** works without configuration while the workspace's network policy allows full outbound access. With a policy that restricts egress, an account admin adds the Entropy Data host to its allowed domains: account console > *Security* > *Networking* > *Context-based ingress & egress control* > the policy's *Egress* tab > *Add destination* (Premium tier).
# MAGIC - **Classic compute:** the cluster's network (NSG, firewall, proxy) must allow HTTPS to the Entropy Data host.
# MAGIC - **Entropy Data on a private network (self-hosted):** serverless reaches it through a private endpoint rule of a network connectivity configuration (NCC). Classic compute reaches it through the routing of its own VNet or VPC.
# MAGIC - **Entropy Data behind an IP allowlist:** allow the outbound IP ranges of Databricks for your region, published at `https://www.databricks.com/networking/v1/ip-ranges.json` (entries with `type` `outbound`). They change, so automate the update.
# MAGIC - Unity Catalog is read inside the workspace, with no connection from outside.
# MAGIC
# MAGIC The menu names are those of Azure Databricks. AWS and GCP have the same settings under their own names.
# MAGIC
# MAGIC ## How it works
# MAGIC
# MAGIC - Catalogs that Databricks provides (`system`, `samples`, `hive_metastore`) are left out, unless named in *Catalogs*.
# MAGIC - Unity Catalog is read as the identity that runs the notebook or job. It sees what that identity may browse.
# MAGIC - The Entropy Data API key is read from a Databricks secret (scope and key are set below), unless one is entered in the parameter *API key*.
# MAGIC - Assets of this sync whose table no longer exists are deleted. Owner, links and tags set in Entropy Data are kept.

# COMMAND ----------

dbutils.widgets.text("entropy_data_host", "https://api.entropy-data.com", "Entropy Data host")
dbutils.widgets.text("secret_scope", "entropy-data", "Secret scope")
dbutils.widgets.text("secret_key", "api-key", "Secret key")
# For a first test only: a widget value is stored with the notebook and readable by everyone who can open it.
dbutils.widgets.text("api_key", "", "API key (testing only, prefer the secret)")
dbutils.widgets.text("catalogs", "", "Catalogs (comma separated, empty = all)")
dbutils.widgets.text("owner", "", "Owner team id for new assets (optional)")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry run")
dbutils.widgets.dropdown("delete_missing", "true", ["true", "false"], "Delete assets whose table is gone")
dbutils.widgets.dropdown("lineage", "false", ["true", "false"], "Write lineage (optional)")

# COMMAND ----------

import re

import requests
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, PermissionDenied

HOST = dbutils.widgets.get("entropy_data_host").rstrip("/")
CATALOGS = [c.strip() for c in dbutils.widgets.get("catalogs").split(",") if c.strip()]
OWNER = dbutils.widgets.get("owner").strip() or None
DRY_RUN = dbutils.widgets.get("dry_run") == "true"
DELETE_MISSING = dbutils.widgets.get("delete_missing") == "true"
SOURCE = "unity"
# Tells these assets apart from those of other syncs with the same source, such as the Databricks connector.
SYNCED_BY = "databricks-notebook"
NOTEBOOK_VERSION = "0.1.0"
VIEW_TYPES = {"VIEW", "MATERIALIZED_VIEW"}
WRITER_FOOTER = "\n\n---\n"
# Catalogs Databricks provides itself. They are skipped unless named in the catalogs widget.
SYSTEM_CATALOGS = {"system", "samples", "hive_metastore", "__databricks_internal"}

w = WorkspaceClient()
workspace_url = w.config.host.rstrip("/")

def api_key():
    """The key from the secret, unless one was entered as a parameter for a first test."""
    entered = dbutils.widgets.get("api_key").strip()
    if entered:
        print("Using the API key entered as a parameter. Move it to a Databricks secret and clear the parameter before scheduling.")
        return entered
    return dbutils.secrets.get(dbutils.widgets.get("secret_scope"), dbutils.widgets.get("secret_key"))


session = requests.Session()
if not DRY_RUN:
    session.headers["x-api-key"] = api_key()


def asset_id_of(full_name):
    return "unity-" + re.sub(r"[^A-Za-z0-9._-]", "_", full_name)


def existing_assets():
    """The assets an earlier run of this sync wrote, by id."""
    assets, page = {}, 0
    while True:
        response = session.get(f"{HOST}/api/assets", params={"source": SOURCE, "p": page}, timeout=60)
        response.raise_for_status()
        batch = response.json()
        assets.update({a["id"]: a for a in batch})
        if 'rel="next"' not in response.headers.get("Link", ""):
            return assets
        page += 1


def without_writer_marker(comment):
    """The comment without the footer the Entropy Data metadata writer appends to it."""
    if not comment or WRITER_FOOTER not in comment:
        return comment
    head, _, marker = comment.rpartition(WRITER_FOOTER)
    return head if marker.strip().startswith("entropy-data:") else comment


def read_tags():
    """Unity Catalog tags by lower-cased table name and (table, column) name, read once from the system catalog."""
    table_tags, column_tags = {}, {}
    try:
        for r in spark.sql("SELECT catalog_name, schema_name, table_name, tag_name, tag_value FROM system.information_schema.table_tags").collect():
            table_tags.setdefault(f"{r[0]}.{r[1]}.{r[2]}".lower(), []).append((r[3], r[4] or ""))
        for r in spark.sql("SELECT catalog_name, schema_name, table_name, column_name, tag_name, tag_value FROM system.information_schema.column_tags").collect():
            column_tags.setdefault((f"{r[0]}.{r[1]}.{r[2]}".lower(), r[3].lower()), []).append((r[4], r[5] or ""))
    except Exception as e:
        notes.append(f"Tags were not read: {str(e).splitlines()[0][:200]}")
    return table_tags, column_tags


def tags_of(assignments):
    """Tags as key:value, the link to a concept, and whether the comment is that concept's text (the writer's own tags)."""
    tags = [k if not v.strip() else f"{k}:{v}" for k, v in assignments if not k.startswith("entropy_data_")]
    concept_url = next((v for k, v in assignments if k == "entropy_data_concept_url" and v.strip()), None)
    comment_from_concept = any(k == "entropy_data_comment_source" and v == "concept" for k, v in assignments)
    return tags, concept_url, comment_from_concept


def three_part_name_of(source):
    parts = [p.strip("`") for p in str(source).strip().split(".")]
    return parts if len(parts) == 3 and all(p and " " not in p for p in parts) else None


def metric_view_of(table):
    try:
        view = yaml.safe_load(table.view_definition or "")
        return view if isinstance(view, dict) else None
    except Exception:
        return None


def metric_view_sources_of(node):
    sources = [node["source"]] if isinstance(node.get("source"), str) else []
    for join in node.get("joins") or []:
        if isinstance(join, dict):
            sources += metric_view_sources_of(join)
    return sources


def metric_view_items_of(view, table):
    """By column name, the kind (dimension or measure) and the expression of each field and measure."""
    source = view.get("source") if isinstance(view.get("source"), str) and three_part_name_of(view["source"]) else None
    items, wildcard = {}, False
    for key, kind in (("fields", "dimension"), ("dimensions", "dimension"), ("measures", "measure")):
        for item in view.get(key) or []:
            if not isinstance(item, dict):
                continue
            if isinstance(item.get("name"), str):
                entry = {"kind": kind}
                if item.get("expr") is not None and not isinstance(item["expr"], (dict, list)):
                    entry["expression"] = str(item["expr"])
                if source:
                    entry["baseTable"] = source.strip()
                items[item["name"]] = entry
            elif kind == "dimension" and re.fullmatch(r"source\.\*", str(item.get("expr", "")).strip()):
                wildcard = True
    if wildcard:
        for column in table.columns or []:
            if column.name and column.name not in items:
                name = column.name if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", column.name) else "`" + column.name.replace("`", "``") + "`"
                items[column.name] = {"kind": "dimension", "expression": "source." + name, **({"baseTable": source.strip()} if source else {})}
    return items


def enum_value(value):
    return getattr(value, "value", value)


def column_of(table, column, primary_key_columns, column_tags, metric_view_items):
    tags, concept_url, comment_from_concept = tags_of(column_tags.get((table.full_name.lower(), (column.name or "").lower()), []))
    description = without_writer_marker(column.comment)
    result = {
        "name": column.name,
        # type_text is the type as Databricks SQL declares it (bigint, varchar(50), decimal(10,2))
        "type": column.type_text or enum_value(column.type_name) or "unknown",
        "qualifiedName": f"{table.full_name}.{column.name}",
        "primaryKey": column.name in primary_key_columns,
        "custom": {
            "partition_index": column.partition_index,
            "position": column.position,
            "type_interval_type": column.type_interval_type,
            "type_json": column.type_json,
            "type_precision": column.type_precision,
            "type_text": column.type_text,
            **metric_view_items.get(column.name, {}),
        },
    }
    if description and not (comment_from_concept and concept_url):
        result["description"] = description
    if column.nullable is not None:
        result["required"] = not column.nullable
    if column.name in primary_key_columns:
        result["primaryKeyPosition"] = primary_key_columns.index(column.name) + 1
    if tags:
        result["tags"] = tags
    if concept_url:
        result["links"] = {"semantics": concept_url}
    return result


def asset_of(type, name, full_name, description, parent_id=None, columns=None, custom=None, tags=None, links=None, uses=None):
    source_url = f"{workspace_url}/explore/data/{full_name.replace('.', '/')}"
    relationships = [{"relationshipType": "parent", "assetId": parent_id}] if parent_id else []
    return {
        "id": asset_id_of(full_name),
        "info": {
            "source": SOURCE,
            "sourceId": full_name,
            "sourceUrl": source_url,
            "qualifiedName": full_name,
            "type": type,
            "name": name,
            "version": "1.0",
            "status": "active",
            "description": description,
        },
        "custom": {"host": workspace_url, **(custom or {}), "syncedBy": SYNCED_BY, "syncedByVersion": NOTEBOOK_VERSION},
        "columns": columns or [],
        "relationships": relationships + [{"relationshipType": "uses", "assetId": asset_id_of(u)} for u in (uses or [])],
        "tags": tags or [],
        "links": {"Databricks": source_url, **(links or {})},
    }


def table_asset_of(catalog, schema, table, parent_id, table_tags, column_tags):
    table_type = enum_value(table.table_type) or "TABLE"
    custom = {
        "catalog": catalog.name, "schema": schema.name, "table": table.name,
        "createdOn": table.created_at, "owner": table.owner,
        "data_source_format": enum_value(table.data_source_format), "tableType": table_type,
    }
    view = metric_view_of(table) if table_type == "METRIC_VIEW" else None
    uses = []
    if table_type == "METRIC_VIEW":
        asset_type = "databricks_metric_view"
        if table.view_definition and table.view_definition.strip():
            # The YAML of the metric view, which the semantic model import converts
            custom["sourceDefinition"] = {"language": "yaml", "content": table.view_definition}
        if view:
            uses = list(dict.fromkeys(".".join(n) for n in map(three_part_name_of, metric_view_sources_of(view)) if n))
    else:
        asset_type = "databricks_view" if table_type in VIEW_TYPES else "databricks_table"
    primary_key_columns = next((list(c.primary_key_constraint.child_columns or []) for c in (table.table_constraints or [])
                                if c.primary_key_constraint), [])
    tags, concept_url, comment_from_concept = tags_of(table_tags.get(table.full_name.lower(), []))
    description = without_writer_marker(table.comment)
    items = metric_view_items_of(view, table) if view else {}
    return asset_of(
        asset_type, table.name, table.full_name, None if comment_from_concept and concept_url else description, parent_id,
        columns=[column_of(table, c, primary_key_columns, column_tags, items) for c in (table.columns or [])],
        custom=custom, tags=tags, links={"semantics": concept_url} if concept_url else None, uses=uses,
    )


def listed(what, name, items):
    """The items, or none where the identity cannot list them."""
    try:
        return list(items())
    except (PermissionDenied, NotFound) as e:
        skipped.append(f"{what} {name}: {str(e).splitlines()[0][:200]}")
        skipped_names.append(name.lower())
        return []


def is_system_catalog(catalog):
    catalog_type = enum_value(catalog.catalog_type) or ""
    return catalog.name.lower() in SYSTEM_CATALOGS or "SYSTEM" in catalog_type or "INTERNAL" in catalog_type


def read_unity_catalog():
    assets = []
    table_tags, column_tags = read_tags()
    # include_browse: objects the identity may only browse come with their metadata, as in Catalog Explorer
    for catalog in w.catalogs.list(include_browse=True):
        if CATALOGS and catalog.name not in CATALOGS:
            continue
        if not CATALOGS and is_system_catalog(catalog):
            excluded.append(catalog.name)
            continue
        schemas = listed("catalog", catalog.name, lambda: w.schemas.list(catalog_name=catalog.name, include_browse=True))
        if not schemas:
            continue
        catalog_asset = asset_of("databricks_catalog", catalog.name, catalog.full_name or catalog.name, catalog.comment,
                                 custom={"catalog": catalog.name})
        assets.append(catalog_asset)
        for schema in schemas:
            if schema.name.lower() == "information_schema":
                continue
            schema_asset = asset_of("databricks_schema", schema.name, schema.full_name, schema.comment, catalog_asset["id"],
                                    custom={"catalog": catalog.name, "schema": schema.name})
            assets.append(schema_asset)
            # omit_properties: the delta.* and statistics internals of a table are not metadata of the asset
            tables = listed("schema", schema.full_name, lambda: w.tables.list(
                catalog_name=catalog.name, schema_name=schema.name, include_browse=True, omit_properties=True))
            for table in tables:
                assets.append(table_asset_of(catalog, schema, table, schema_asset["id"], table_tags, column_tags))
    return assets


def keep_what_entropy_data_owns(asset, existing):
    """A PUT replaces the asset, so owner, links and tags set in Entropy Data are carried over."""
    owner = (existing or {}).get("info", {}).get("owner") or OWNER
    if owner:
        asset["info"]["owner"] = owner
    if existing:
        # Links and tags added in Entropy Data stay, next to the ones read from Unity Catalog.
        asset["links"] = {**(existing.get("links") or {}), **asset["links"]}
        asset["tags"] = list(dict.fromkeys(asset["tags"] + (existing.get("tags") or [])))
    return asset


skipped, skipped_names, excluded, notes = [], [], [], []
assets = read_unity_catalog()
print(f"Entropy Data asset sync {NOTEBOOK_VERSION}: read {len(assets)} assets from Unity Catalog ({workspace_url})")
for line in skipped:
    print(f"  SKIPPED {line}")
if excluded:
    print(f"  Excluded system catalogs: {', '.join(excluded)}")
for note in notes:
    print(f"  NOTE {note}")

if DRY_RUN:
    for asset in assets:
        print(f"  {asset['info']['type']:20} {asset['info']['qualifiedName']}  ({len(asset['columns'])} columns)")
    print("Dry run: nothing was written to Entropy Data.")
    summary = f"Dry run: read {len(assets)} assets, skipped {len(skipped)}, excluded catalogs: {excluded}, notes: {notes}"
else:
    existing = existing_assets()
    failed = []
    for asset in assets:
        response = session.put(f"{HOST}/api/assets/{asset['id']}", json=keep_what_entropy_data_owns(asset, existing.get(asset["id"])), timeout=60)
        if not response.ok:
            failed.append((asset["id"], response.status_code, response.text[:300]))

    # Only assets this sync wrote before (ids starting with unity-) are deleted, and only on a run over all catalogs
    # or for the catalogs it was limited to: a filtered run must not delete the other catalogs' assets.
    written = {a["id"] for a in assets}
    in_scope = lambda a: not CATALOGS or (a.get("info", {}).get("qualifiedName") or "").split(".")[0] in CATALOGS
    # An asset below a catalog or schema the run could not read is unread, not gone, so it stays.
    unread = lambda a: any(((a.get("info", {}).get("qualifiedName") or "").lower() + ".").startswith(n + ".") for n in skipped_names)
    gone = [a for i, a in existing.items() if DELETE_MISSING and i.startswith("unity-") and i not in written and in_scope(a) and not unread(a)]
    deleted = 0
    for asset in gone:
        response = session.delete(f"{HOST}/api/assets/{asset['id']}", timeout=60)
        if response.ok:
            deleted += 1
        else:
            failed.append((asset["id"], response.status_code, response.text[:300]))

    summary = (f"Written: {len(assets) - len([f for f in failed if f[0] in written])}, deleted: {deleted}, failed: {len(failed)}, "
               f"skipped: {len(skipped)}, excluded catalogs: {excluded}, notes: {notes}")
    print(summary)
    for asset_id, status, body in failed:
        print(f"  FAILED {asset_id}: {status} {body}")
    if failed:
        raise Exception(f"{len(failed)} assets could not be synchronized")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: lineage
# MAGIC
# MAGIC With *Write lineage* set to true, the table and column lineage of Unity Catalog is written to Entropy Data as OpenLineage events.
# MAGIC
# MAGIC - Only tables and views that a data product in Entropy Data holds get lineage, as with the built-in Databricks integration: an event belongs to a data product.
# MAGIC - Lineage is read from the system tables `system.access.table_lineage` and `system.access.column_lineage`, for the last 90 days. An account admin must have enabled the `system.access` schema, and the identity needs `SELECT` on both tables.
# MAGIC - The API key needs `DATAPRODUCT_EDIT` in addition.
# MAGIC - Each run replaces the event of a table, so events do not pile up.

# COMMAND ----------

import uuid
from datetime import datetime, timezone

LINEAGE = dbutils.widgets.get("lineage") == "true"
LINEAGE_DAYS = 90
PRODUCER = "https://github.com/entropy-data/entropy-data-databricks-asset-sync-notebook"
# The names the built-in Databricks integration gives its events, so that both meet in one graph
DATASET_NAMESPACE = "databricks://" + workspace_url.split("://", 1)[1]
JOB_NAMESPACE = DATASET_NAMESPACE + "/unity-catalog"


def assets_held_by(node):
    """The asset ids a data product or an output port holds: `assets`, or the custom property `assets` in ODPS."""
    held = list(node.get("assets") or [])
    for custom_property in node.get("customProperties") or []:
        if isinstance(custom_property, dict) and custom_property.get("property") == "assets":
            held += custom_property.get("value") or []
    return [a if isinstance(a, str) else (a.get("assetId") or a.get("id")) for a in held]


def data_products_by_asset():
    """For each asset id a data product holds: the data product and, where an output port holds it, the output port."""
    owners, page = {}, 0
    while True:
        response = session.get(f"{HOST}/api/dataproducts", params={"p": page}, timeout=60)
        response.raise_for_status()
        for data_product in response.json():
            for a in assets_held_by(data_product):
                owners.setdefault(a, (data_product["id"], None))
            for output_port in data_product.get("outputPorts") or []:
                for a in assets_held_by(output_port):
                    owners[a] = (data_product["id"], output_port.get("id") or output_port.get("name"))
        if 'rel="next"' not in response.headers.get("Link", ""):
            return owners
        page += 1


def sql_list(names):
    return ", ".join("'" + n.replace("'", "''") + "'" for n in names)


def read_lineage(table_names):
    """Upstream tables and column lineage of the tables, by lower-cased table name."""
    upstream, columns = {}, {}
    if not table_names:
        return upstream, columns
    where = (f"lower(target_table_full_name) IN ({sql_list(table_names)}) AND source_table_full_name IS NOT NULL "
             f"AND lower(source_table_full_name) <> lower(target_table_full_name) AND event_time > current_date() - INTERVAL {LINEAGE_DAYS} DAYS")
    for r in spark.sql(f"SELECT DISTINCT lower(target_table_full_name), source_table_full_name FROM system.access.table_lineage WHERE {where}").collect():
        upstream.setdefault(r[0], []).append(r[1])
    for r in spark.sql(f"SELECT DISTINCT lower(target_table_full_name), target_column_name, source_table_full_name, source_column_name "
                       f"FROM system.access.column_lineage WHERE {where} AND target_column_name IS NOT NULL AND source_column_name IS NOT NULL").collect():
        columns.setdefault(r[0], {}).setdefault(r[1], []).append((r[2], r[3]))
    return upstream, columns


def dataset_of(full_name, known_assets, fields=None, column_lineage=None):
    facets = {}
    if fields:
        facets["schema"] = {"_producer": PRODUCER, "_schemaURL": "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json",
                            "fields": [{"name": f["name"], "type": f["type"]} for f in fields]}
    if column_lineage:
        facets["columnLineage"] = {
            "_producer": PRODUCER, "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json",
            "fields": {column: {"inputFields": [
                {"namespace": DATASET_NAMESPACE, "name": source, "field": field, "transformations": [{"type": "DIRECT", "subtype": "IDENTITY"}]}
                for source, field in sources]} for column, sources in column_lineage.items()},
        }
    if asset_id_of(full_name) in known_assets:
        facets["entropy_data"] = {"_producer": PRODUCER, "_schemaURL": "https://entropy-data.com/spec/facets/1-0-0/EntropyDataDatasetFacet.json",
                                  "assetId": asset_id_of(full_name)}
    return {"namespace": DATASET_NAMESPACE, "name": full_name, **({"facets": facets} if facets else {})}


def lineage_event_of(asset, owner, sources, column_lineage, known_assets):
    full_name = asset["info"]["qualifiedName"]
    data_product_id, output_port_id = owner
    run_facet = {"_producer": PRODUCER, "_schemaURL": "https://entropy-data.com/spec/facets/1-0-0/EntropyDataRunFacet.json",
                 "dataProductId": data_product_id, "assetId": asset["id"], "assetName": full_name}
    if output_port_id:
        run_facet["outputPortId"] = output_port_id
    return {
        "eventType": "COMPLETE",
        "eventTime": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "producer": PRODUCER,
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "job": {"namespace": JOB_NAMESPACE, "name": full_name, "facets": {"jobType": {
            "_producer": PRODUCER, "_schemaURL": "https://openlineage.io/spec/facets/2-0-3/JobTypeJobFacet.json",
            "processingType": "BATCH", "integration": "DATABRICKS",
            "jobType": "TABLE" if asset["info"]["type"] == "databricks_table" else "VIEW"}}},
        # The same run id on every run, so that a run replaces the event of its table
        "run": {"runId": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{JOB_NAMESPACE}/table:{full_name.lower()}")), "facets": {"entropy_data": run_facet}},
        "inputs": [dataset_of(source, known_assets) for source in sorted(set(sources))],
        "outputs": [dataset_of(full_name, known_assets, asset["columns"], column_lineage)],
    }


def write_lineage():
    table_assets = {a["id"]: a for a in assets if a["info"]["type"] in ("databricks_table", "databricks_view", "databricks_metric_view")}
    if DRY_RUN and "x-api-key" not in session.headers:
        session.headers["x-api-key"] = api_key()
    owners = {i: o for i, o in data_products_by_asset().items() if i in table_assets}
    held = {table_assets[i]["info"]["qualifiedName"].lower(): table_assets[i] for i in owners}
    upstream, column_lineage = read_lineage(list(held))
    known_assets = {a["id"] for a in assets}
    stored, failures = 0, []
    for name, asset in held.items():
        event = lineage_event_of(asset, owners[asset["id"]], upstream.get(name, []), column_lineage.get(name, {}), known_assets)
        if DRY_RUN:
            print(f"  {name} <- {[i['name'] for i in event['inputs']]}  ({len(column_lineage.get(name, {}))} columns with lineage)")
            continue
        # The event of the last run goes first; a table without upstream tables keeps none
        response = session.delete(f"{HOST}/api/v1/lineage", params={"runId": event["run"]["runId"]}, timeout=60)
        if response.ok and event["inputs"]:
            response = session.post(f"{HOST}/api/v1/lineage", json=event, timeout=60)
            stored += 1 if response.ok else 0
        if not response.ok:
            failures.append(f"{name}: {response.status_code} {response.text[:300]}")
    with_lineage = len([n for n in held if upstream.get(n)])
    result = f"Lineage: {len(held)} tables in data products, {with_lineage} with upstream tables, {stored} events stored, failed: {len(failures)}"
    print(result)
    for failure in failures:
        print(f"  FAILED {failure}")
    return result, failures


if LINEAGE:
    lineage_summary, lineage_failures = write_lineage()
    summary += " | " + lineage_summary
    if lineage_failures:
        raise Exception(f"Lineage of {len(lineage_failures)} tables could not be written")

# COMMAND ----------

# The summary shows up as the output of a job run.
dbutils.notebook.exit(summary)
