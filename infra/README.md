# Dagster Infra Overview

A Dagster OSS [deployment](https://docs.dagster.io/deployment/oss/oss-deployment-architecture) is made of four parts

1. dagster-webserver
2. dagster-daemon
3. code locations
4. a database
5. executors (compute backend)

## dagster-webserver

This is the UI of the instance where users can monitor and operate workflows.

Our dagster-webserver is running as a Container App named [dagster](https://portal.azure.com/#@ext.cdc.gov/resource/subscriptions/ef340bd6-2809-4635-b18b-7e6583a8803b/resourceGroups/EXT-EDAV-CFA-PRD/providers/Microsoft.App/containerApps/dagster/containerapp) and is visible from the VAP at [http://dagster.apps.edav.ext.cdc.gov].
A Container App is ideal for this use case since it gives us the ability to perform seamless deployments and rollbacks and can maintain a stable DNS name.

## dagster-daemon

The dagster daemon is a process that polls for available jobs that have been scheduled by the UI.

Our dagster-daemon is running as a sidecar container in the same Container App as the dagster-webserver. This co-location helps ensure the daemon and webserver are using the same dagster.yaml and workspace.yaml

## Code locations

Code locations are the source of Dagster workflows.

Our code locations are currently deployed as small Azure Container Apps (ACA). Using ACA allows each location to have totally independent dependencies according to what is specified in the location's Dockerfile, while maintaining stable DNS names across restarts.

### Watchdog alerts

Use one pair of Azure Monitor alert rules per Log Analytics workspace. The rules cover all `dcl-*` Container Apps sending console logs to that workspace and evaluate each app separately.

- **Log Analytics workspace resource ID:** In the Azure portal, open a `dcl-*` Container App and follow its **Container Apps Environment** link. Under **Monitoring → Logging options**, find the connected Log Analytics workspace. If the destination is **Azure Monitor**, check **Diagnostic settings** on the environment or app for the workspace receiving console logs. In that workspace, open **Overview → JSON View** and copy `id`, the full path containing `/providers/Microsoft.OperationalInsights/workspaces/`. The **Workspace ID** GUID is a different value.
- **Action Group resource ID:** In the Azure portal, go to **Monitor → Alerts → Action groups** and open **KeyVaultExpiryAlertsAction** to see its resource ID in **JSON View**. The script builds this ID using the same subscription and resource group as the workspace.

The script targets `EXT-EDAV-CFA-RESOURCE-LOGS-WORKSPACE-PRD` and its
`ContainerAppConsoleLogs_CL` table and sends notifications to **KeyVaultExpiryAlertsAction**.
It resolves the subscription using the signed-in Azure identity or
`CFA_DAGSTER_AZURE_SUBSCRIPTION_ID` if set. From the repository root, preview
the rules before applying them:

```bash
uv run --project infra scripts/enable_code_server_watchdog_alerts.py --dry-run
```

A dry run may look up the subscription but does not create or update Azure
resources. Remove `--dry-run` to apply the rules.

## The Database

A database is required to store all the metadata Dagster uses to orchestrate and monitor runs.

We have one Azure PostgreSQL database for development named [cfa-pg-dagster-dev](https://portal.azure.com/#@ext.cdc.gov/resource/subscriptions/ef340bd6-2809-4635-b18b-7e6583a8803b/resourceGroups/EXT-EDAV-CFA-PRD/providers/Microsoft.DBforPostgreSQL/flexibleServers/cfa-pg-dagster-dev/overview) and another named [cfa-pg-dagster](https://portal.azure.com/#@ext.cdc.gov/resource/subscriptions/ef340bd6-2809-4635-b18b-7e6583a8803b/resourceGroups/EXT-EDAV-CFA-PRD/providers/Microsoft.DBforPostgreSQL/flexibleServers/cfa-pg-dagster/overview) for production.
Azure PostgreSQL is robust and offers the flexibility to size up the database if development or production needs exceed current capacity
