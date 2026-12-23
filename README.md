# I3X4Databricks
I3X API wrapper for Azure Databricks.

It serves the OPC UA data that [`SetupDatabricks.sh`](https://github.com/digitaltwinconsortium/AutomotiveManufacturingDTDLOntology/blob/main/Deployment/SetupDatabricks.sh) sets up in a Unity Catalog schema, and queries it through the [SQL Statement Execution API](https://docs.databricks.com/api/azure/workspace/statementexecution) of a Databricks SQL warehouse. It is the Databricks counterpart of [I3X4Kusto](https://github.com/barnstee/I3X4Kusto).

| Table / view | Used for |
| --- | --- |
| `opcua_metadata_lkv` | Objects, object types, namespaces and the ISA-95 hierarchy |
| `opcua_metadata_raw` | Namespaces of producers that don't send one per variable, e.g. Azure IoT Operations. Created by the ingestion job; optional |
| `opcua_telemetry` | Current values, history and subscriptions |

## Supported i3X 1.0 capabilities
This adapter implements the read/query and subscription surface of the [i3X 1.0 API](https://api.i3x.dev/v1/docs). `GET /v1/info` advertises the exact capabilities, and the Swagger UI is available at `/swagger`.

- **Query** (`GET /objects`, `POST /objects/list|related|value|history`, `GET/POST` object & relationship types, `GET /namespaces`), including historical values.
  - A current value is the latest reading of the last hour. Variables without one return 404.
  - Values are returned as strings, as they are stored in `opcua_telemetry`.
  - `maxDepth` follows the specification: `0` is unlimited, `1` (default) doesn't recurse, and `n` descends `n - 1` levels.
- **Subscriptions** (`POST /subscriptions`, `.../register`, `.../unregister`, `.../list`, `.../delete`, `.../sync`, `.../stream`). A SQL warehouse can't push changes, so `sync` and the SSE `stream` query `opcua_telemetry` for values newer than the last delivered one. Updates for a composition carry an additional `componentId` that names the variable which reported the value. Subscriptions are held in memory, so run a single replica.
- **Related objects** honor `relationshipType` and its direction: `HasComponent`, `HasOrderedComponent`, `Organizes` and `HasProperty` return an object's children, and their reverses (`ComponentOf`, `OrganizedBy`, ...) its parent. The hierarchy is `Enterprise > Site > Area > Line > Workcell`; empty levels are skipped, and variables without any of them are grouped by namespace.
- **Writes** (`PUT /objects/value|history`) are **not** implemented.

If Databricks can't be queried, the API returns HTTP 502 (or 503 if it isn't configured) rather than an empty result. The cause is written to the server log.

## Mandatory Environment Variables
* `DATABRICKS_WORKSPACE_URL`: workspace host name or https URL, e.g. `adb-1234567890123456.7.azuredatabricks.net`.
* `I3X_BASIC_AUTH_USERNAME` / `I3X_BASIC_AUTH_PASSWORD` and/or `I3X_OAUTH2_AUTHORITY`: authentication of API clients, see [Security](#security).

## Optional Environment Variables
Databricks (the names match `SetupDatabricks.sh` where it has an equivalent):
* `WAREHOUSE_NAME`: SQL warehouse to use. Default `ManufacturingOntologies`.
* `DATABRICKS_WAREHOUSE_ID`: ID of the SQL warehouse. Takes precedence over `WAREHOUSE_NAME` and saves the lookup.
* `UC_CATALOG`: Unity Catalog catalog. Defaults to the warehouse's current catalog, like the setup script.
* `UC_SCHEMA`: schema in that catalog. Default `ontologies`.
* `MANAGED_IDENTITY_CLIENT_ID`, `AZURE_TENANT_ID`, `WORKSPACE_RESOURCE_ID`, `DATABRICKS_TOKEN`: see [Access to Databricks](#access-to-databricks).

API:
* `I3X_CORS_ORIGINS`: comma-separated list of allowed CORS origins. When unset, all origins are allowed so that browser-based i3X clients work. Restrict it in production.
* `I3X_STREAM_POLL_MS`: poll interval of an SSE stream in milliseconds. Default 2000, minimum 250.
* `I3X_METADATA_CACHE_SECONDS`: how long the object hierarchy is cached. Default 60, 0 disables the cache.
* `I3X_HISTORY_MAX_ROWS`: maximum number of readings per history request. Default 500000. When more match, the newest are returned with HTTP 206.
* `I3X_OAUTH2_AUTHORITY`, `I3X_OAUTH2_AUDIENCE`, `I3X_OAUTH2_ISSUER`: see [Security](#security).

## Access to Databricks
The adapter signs in with Microsoft Entra ID:
* **Hosted on Azure**: set `MANAGED_IDENTITY_CLIENT_ID` to the client ID of a user-assigned managed identity.
* **Local development**: leave it unset to use `DefaultAzureCredential`, e.g. your `az login` or Visual Studio account. Set `AZURE_TENANT_ID` if the workspace is in another tenant.
* **Personal access token**: set `DATABRICKS_TOKEN` to use one instead of Entra ID.

The identity needs:
1. Access to the workspace: add it as a user or service principal. Alternatively, an identity with the Azure *Contributor* role on the workspace can sign in when `WORKSPACE_RESOURCE_ID` is set to the workspace's Azure resource ID, but that grants far more access than the adapter needs.
2. **CAN USE** permission on the SQL warehouse.
3. `USE CATALOG`, `USE SCHEMA` and `SELECT` on the schema. The setup script grants these to all account users by default.

## Cost
Every query runs on the SQL warehouse, which stops automatically when idle (after 10 minutes with the setup script's settings). **An open SSE stream, or a client that keeps calling `sync`, prevents that and is billed continuously.** A larger `I3X_STREAM_POLL_MS` reduces the load but doesn't let the warehouse stop. The first request after a stop takes longer because the warehouse has to start.

## Security
Authentication is **mandatory** and **cannot be turned off**. A request is accepted if it satisfies either configured method. If none is configured, the API returns HTTP 503.

1. **HTTP Basic**: set `I3X_BASIC_AUTH_USERNAME` and `I3X_BASIC_AUTH_PASSWORD`.
2. **OAuth2 / OpenID Connect bearer tokens**: set `I3X_OAUTH2_AUTHORITY` to the authority's base URL. Tokens are validated against its OIDC metadata (issuer, signing keys, audience and expiry).
   * `I3X_OAUTH2_AUDIENCE`: accepted audiences, comma-separated. **When unset, the audience is not validated**, so any token issued by the authority is accepted.
   * `I3X_OAUTH2_ISSUER`: expected issuer. Defaults to the one advertised by the authority.

`GET /v1/info`, the Swagger UI / OpenAPI documents and CORS preflight requests don't require authentication. All API clients see the same data: queries use the adapter's identity, not the caller's.

The container serves plain HTTP on port 8080, so put it behind a TLS-terminating ingress. Keep passwords and tokens in a secret store and out of `launchSettings.json`, which is under source control.

## Run
```bash
az login
export DATABRICKS_WORKSPACE_URL="adb-1234567890123456.7.azuredatabricks.net"
export I3X_BASIC_AUTH_USERNAME="i3x"
export I3X_BASIC_AUTH_PASSWORD="<strong-password>"
dotnet run --launch-profile http

curl -u "i3x:<strong-password>" "http://localhost:5162/v1/objects?root=true"
```

As a container:
```bash
docker build -t i3x4databricks .
docker run -p 8080:8080 \
  -e DATABRICKS_WORKSPACE_URL -e DATABRICKS_TOKEN \
  -e I3X_BASIC_AUTH_USERNAME -e I3X_BASIC_AUTH_PASSWORD \
  i3x4databricks
```

## Build Status
[![Docker](https://github.com/barnstee/I3X4Databricks/actions/workflows/docker-publish.yml/badge.svg)](https://github.com/barnstee/I3X4Databricks/actions/workflows/docker-publish.yml)
