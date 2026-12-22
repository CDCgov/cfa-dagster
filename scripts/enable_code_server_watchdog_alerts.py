"""Create or update the Azure Monitor alerts for Dagster code-server watchdogs."""

import argparse
import json
import re
from urllib.parse import quote

import requests
from azure.core.exceptions import AzureError
from azure.identity import DefaultAzureCredential

from cfa_dagster import get_subscription_id

ARM_URL = "https://management.azure.com"
RESOURCE_GROUP = "EXT-EDAV-CFA-PRD"
WORKSPACE_NAME = "EXT-EDAV-CFA-RESOURCE-LOGS-WORKSPACE-PRD"
ACTION_GROUP_NAME = "KeyVaultExpiryAlertsAction"
WORKSPACE_API_VERSION = "2023-09-01"
# The 2021-08-01 API only accepts global Action Groups.
ALERT_API_VERSION = "2023-12-01"
SUBSCRIPTION_ID_PATTERN = r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"


def build_rules(
    args, workspace_id: str, action_group_id: str, location: str
) -> dict:
    console_logs = (
        "ContainerAppConsoleLogs_CL\n"
        '| where ContainerAppName_s startswith "dcl-"'
    )
    failure_query = (
        f"{console_logs}\n"
        '| where Log_s contains "Code-server watchdog stopped after unsuccessful recovery"\n'
        '    or Log_s contains "Code-server child did not start within"'
    )
    repeated_query = (
        f"{console_logs}\n"
        '| where Log_s contains "Reloading code-server child (attempt 1/"'
    )
    rules = {}
    for suffix, description, query, window, threshold, severity in (
        (
            "recovery-failed",
            "A Dagster code-server child missed its startup deadline or the watchdog gave up.",
            failure_query,
            "PT15M",
            1,
            2,
        ),
        (
            "repeated-recovery",
            "The watchdog began multiple recovery episodes for the same Container App.",
            repeated_query,
            "PT30M",
            args.repeat_threshold,
            3,
        ),
    ):
        name = f"dagster-code-location-{suffix}"
        rules[name] = {
            "location": location,
            "kind": "LogAlert",
            "properties": {
                "displayName": name,
                "description": description,
                "enabled": True,
                "severity": severity,
                "scopes": [workspace_id],
                "evaluationFrequency": "PT5M",
                "windowSize": window,
                "autoMitigate": True,
                "criteria": {
                    "allOf": [
                        {
                            "query": f"{query}\n| project TimeGenerated, AppName = ContainerAppName_s",
                            "timeAggregation": "Count",
                            "operator": "GreaterThanOrEqual",
                            "threshold": threshold,
                            "dimensions": [
                                {
                                    "name": "AppName",
                                    "operator": "Include",
                                    "values": ["*"],
                                }
                            ],
                            "failingPeriods": {
                                "numberOfEvaluationPeriods": 1,
                                "minFailingPeriodsToAlert": 1,
                            },
                        }
                    ]
                },
                "actions": {"actionGroups": [action_group_id]},
            },
        }
    return rules


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repeat-threshold",
        type=int,
        default=3,
        help="Recovery episodes per app in 30 minutes (default: 3)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the rules without creating or updating them",
    )
    args = parser.parse_args()

    if args.repeat_threshold < 1:
        parser.error("--repeat-threshold must be at least 1")

    try:
        with DefaultAzureCredential() as credential:
            subscription_id = get_subscription_id(credential)
            if not re.fullmatch(
                SUBSCRIPTION_ID_PATTERN, subscription_id, re.IGNORECASE
            ):
                parser.error("Resolved subscription ID is not a valid GUID")
            resource_group_id = f"/subscriptions/{subscription_id}/resourceGroups/{RESOURCE_GROUP}"
            workspace_id = (
                f"{resource_group_id}/providers/Microsoft.OperationalInsights"
                f"/workspaces/{WORKSPACE_NAME}"
            )
            action_group_id = (
                f"{resource_group_id}/providers/Microsoft.Insights"
                f"/actionGroups/{ACTION_GROUP_NAME}"
            )
            if args.dry_run:
                rules = build_rules(
                    args, workspace_id, action_group_id, "<workspace location>"
                )
                print(json.dumps(rules, indent=2))
                return
            token = credential.get_token(f"{ARM_URL}/.default")

        with requests.Session() as session:
            session.headers["Authorization"] = f"Bearer {token.token}"
            response = session.get(
                ARM_URL + quote(workspace_id),
                params={"api-version": WORKSPACE_API_VERSION},
                timeout=30,
            )
            response.raise_for_status()
            rules = build_rules(
                args,
                workspace_id,
                action_group_id,
                response.json()["location"],
            )
            rules_url = (
                f"{ARM_URL}{quote(resource_group_id)}/providers/Microsoft.Insights"
                "/scheduledQueryRules"
            )
            for name, rule in rules.items():
                response = session.put(
                    f"{rules_url}/{quote(name)}",
                    params={"api-version": ALERT_API_VERSION},
                    json=rule,
                    timeout=60,
                )
                response.raise_for_status()
                print(f"Enabled {name}")
    except requests.HTTPError as exc:
        parser.exit(1, f"{exc}\n{exc.response.text}\n")
    except (AzureError, requests.RequestException, RuntimeError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
