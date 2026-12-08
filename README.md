Entropy Data Asset Sync Notebook for Databricks
===

A Databricks notebook that reads catalogs, schemas, tables and views from Unity Catalog and writes them to [Entropy Data](https://entropy-data.com) as assets. Optionally it also writes table and column lineage.

The notebook runs inside your Databricks workspace and only opens outbound connections to Entropy Data. Use it when Entropy Data cannot reach your workspace, for example because of IP access lists or Private Link, and the built-in [Databricks integration](https://docs.entropy-data.com/integrations/databricks) is therefore not an option.

## What it does

- Writes one asset per catalog, schema, table, view and metric view, with columns, column types, comments, primary keys, Unity Catalog tags and a link back to Catalog Explorer.
- Keeps the owner, links and tags that were set on an asset in Entropy Data.
- Deletes its own assets whose table no longer exists.
- Leaves out the catalogs Databricks provides (`system`, `samples`, `hive_metastore`), unless you name them.
- Optional: writes the lineage of tables that a data product holds as OpenLineage events.

Assets are written with the source `unity` and the custom property `syncedBy: databricks-notebook`. Their ids are `unity-<catalog>.<schema>.<table>`.

## Requirements

**Databricks**

- A workspace with Unity Catalog.
- Compute: serverless, or a cluster with Python and the packages `databricks-sdk`, `requests` and `pyyaml`. Nothing has to be installed on serverless.
- The identity that runs the notebook (your user, or the job's *Run as* service principal) needs:
  - `BROWSE` on the catalogs to synchronize, or `USE CATALOG` and `USE SCHEMA`. Only what this identity can see is synchronized.
  - `READ` on the secret scope that holds the API key.
  - Optional, for tags: read access to `system.information_schema.table_tags` and `system.information_schema.column_tags`.
  - Optional, for lineage: `SELECT` on `system.access.table_lineage` and `system.access.column_lineage`. An account admin must have enabled the `system.access` schema.

**Entropy Data**

- An organization-scoped [API key](https://docs.entropy-data.com/authentication) with these permissions:

  | Permission                | Needed for                              |
  |---------------------------|-----------------------------------------|
  | `ASSET_ADD`, `ASSET_EDIT` | Writing assets                          |
  | `ASSET_DELETE`            | Deleting assets whose table is gone     |
  | `DATAPRODUCT_EDIT`        | Lineage (optional)                      |

- Self-hosted: a version of Entropy Data whose `GET /api/assets` supports the `source` filter.

**Networking**

- Outbound HTTPS (port 443) from the compute that runs the notebook to your Entropy Data host. No inbound access to the workspace is needed.
- Serverless compute works without configuration while the workspace's network policy allows full outbound access. With a policy that restricts egress, an account admin adds the Entropy Data host to the policy's allowed domains.
- Classic compute: the cluster's network (NSG, firewall, proxy) must allow HTTPS to the Entropy Data host.
- Self-hosted Entropy Data on a private network: serverless reaches it through a private endpoint rule of a network connectivity configuration (NCC), classic compute through the routing of its own VNet or VPC.
- Entropy Data behind an IP allowlist: allow the outbound IP ranges Databricks publishes for your region at `https://www.databricks.com/networking/v1/ip-ranges.json`. They change, so automate the update.

## Setup

### 1. Store the API key as a secret

```bash
databricks secrets create-scope entropy-data
databricks secrets put-secret entropy-data api-key
```

The second command asks for the key.

### 2. Run the notebook

There are two ways. A job that runs the notebook from this repository is the recommended one for a schedule.

#### Option A: a job from this repository

The job reads the notebook from a release tag of this repository, so nothing is copied into your workspace. To update, change the tag.

1. Download [`job.json`](job.json) and set your Entropy Data host in `entropy_data_host` (`https://api.entropy-data.com` for the cloud version).
2. Create the job:

   ```bash
   databricks jobs create --json @job.json
   ```

3. Run it once from *Jobs & Pipelines*. The job has a daily schedule that is paused, so unpause it when the first run looks right.

`job.json` runs with `dry_run` set to `false`. Set it to `true` for a first run that only reads Unity Catalog.

#### Option B: import the notebook

1. In your workspace, open a folder, choose *Import*, select *URL* and enter:

   ```
   https://raw.githubusercontent.com/entropy-data/entropy-data-databricks-asset-sync-notebook/v0.1.0/entropy_data_asset_sync.py
   ```

2. Open the notebook, set the parameters at the top and choose *Run all*. *Dry run* is on by default, so the first run writes nothing.
3. Set *Dry run* to `false`, run again, and add a schedule with *Schedule*.

## Parameters

| Parameter           | Default                         | Description |
|---------------------|---------------------------------|-------------|
| `entropy_data_host` | `https://api.entropy-data.com`  | The host of your Entropy Data API. |
| `secret_scope`      | `entropy-data`                  | The secret scope that holds the API key. |
| `secret_key`        | `api-key`                       | The key of the secret. |
| `api_key`           |                                 | The API key itself, for a first test only. A parameter value is stored with the notebook and visible to everyone who can open it. Leave it empty to use the secret. |
| `catalogs`          |                                 | Comma-separated catalog names to synchronize. Empty means all catalogs except those Databricks provides. |
| `owner`             |                                 | The ID of the Entropy Data team that owns new assets, for example `data-platform`. An owner an asset already has is kept. |
| `dry_run`           | `true`                          | `true` reads Unity Catalog and prints what would be written. |
| `delete_missing`    | `true`                          | Delete assets of this sync whose table is gone. Needs `ASSET_DELETE`. |
| `lineage`           | `false`                         | Write lineage, see below. |

A job run shows a one-line summary as its output, for example:

```
Written: 178, deleted: 0, failed: 0, skipped: 0, excluded catalogs: ['samples', 'system'], notes: []
```

The run fails if an asset could not be written or deleted, and prints the reason for each.

## Deletion

The notebook deletes only assets whose id starts with `unity-` and that it did not see in the current run. It never deletes:

- assets of catalogs outside the `catalogs` parameter,
- assets below a catalog or schema the identity could not list in this run,
- assets of another source.

## Lineage

With `lineage` set to `true`, the notebook reads `system.access.table_lineage` and `system.access.column_lineage` for the last 90 days and posts one OpenLineage event per table to Entropy Data.

- Only tables and views that a data product in Entropy Data holds get lineage. An event belongs to a data product.
- Every run replaces the event of a table, so events do not pile up.
- The lineage is shown on the data product in Studio.

## Compared with the built-in integration and the connector

|                                          | Built-in ingestion | [Connector](https://github.com/entropy-data/entropy-data-connector-databricks) | This notebook |
|------------------------------------------|:------------------:|:---------:|:-------------:|
| Runs in                                  | Entropy Data       | Your container platform | Your Databricks workspace |
| Needs inbound access to the workspace    | yes                | no        | no            |
| Extra infrastructure                     | none               | a container | none        |
| Access management                        | separate access writer | yes   |               |
| Configured in the Entropy Data UI        | yes                |           |               |

## Versions

Releases are tagged `vX.Y.Z`. Pin a tag in the job or in the import URL. The notebook writes its version to the custom property `syncedByVersion` of every asset.

## License

[MIT](LICENSE)
