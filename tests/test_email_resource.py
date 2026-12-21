from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import requests
from azure.core.exceptions import AzureError

from cfa_dagster import LogicAppEmailResource


def _key_vault_context(endpoint_url: str):
    secret_client = MagicMock()
    secret_client.get_secret.return_value = SimpleNamespace(value=endpoint_url)
    context_manager = MagicMock()
    context_manager.__enter__.return_value = secret_client
    return context_manager


def test_send_notification_uses_default_recipients():
    resource = LogicAppEmailResource(
        default_recipients=["one@cdc.gov", "two@cdc.gov"],
        data_factory_name="test-pipeline",
    )
    response = MagicMock()

    with (
        patch(
            "cfa_dagster.email.resources.AzureKeyVaultResource.get_client",
            return_value=_key_vault_context("https://logic-app.example"),
        ),
        patch(
            "cfa_dagster.email.resources.requests.post", return_value=response
        ) as post,
    ):
        resource.send_notification(
            pipeline_name="pipeline",
            activity="activity",
            error_message="failure",
        )

    post.assert_called_once_with(
        "https://logic-app.example",
        json={
            "EmailTo": "one@cdc.gov;two@cdc.gov",
            "Subject": "Azure CFA Notification : pipeline : activity",
            "DataFactoryName": "test-pipeline",
            "PipelineName": "pipeline",
            "Activity": "activity",
            "ErrorMessage": "failure",
        },
        timeout=30,
    )
    response.raise_for_status.assert_called_once_with()


def test_send_notification_can_override_with_one_recipient():
    resource = LogicAppEmailResource(
        default_recipients=["production@cdc.gov"],
        data_factory_name="test-pipeline",
    )

    with (
        patch(
            "cfa_dagster.email.resources.AzureKeyVaultResource.get_client",
            return_value=_key_vault_context("https://logic-app.example"),
        ),
        patch("cfa_dagster.email.resources.requests.post") as post,
    ):
        resource.send_notification(
            pipeline_name="pipeline",
            activity="activity",
            error_message="failure",
            recipients=["developer@cdc.gov"],
        )

    assert post.call_args.kwargs["json"]["EmailTo"] == "developer@cdc.gov"


def test_send_notification_requires_a_recipient():
    resource = LogicAppEmailResource(
        default_recipients=[], data_factory_name="test-pipeline"
    )

    with pytest.raises(ValueError, match="At least one email recipient"):
        resource.send_notification(
            pipeline_name="pipeline",
            activity="activity",
            error_message="failure",
        )


def test_disabled_resource_does_not_send():
    resource = LogicAppEmailResource(
        default_recipients=[], data_factory_name="test-pipeline", enabled=False
    )

    with patch("cfa_dagster.email.resources.requests.post") as post:
        resource.send_notification(
            pipeline_name="pipeline",
            activity="activity",
            error_message="failure",
        )

    post.assert_not_called()


def test_key_vault_failure_does_not_expose_details():
    resource = LogicAppEmailResource(
        default_recipients=["developer@cdc.gov"],
        data_factory_name="test-pipeline",
    )

    with patch(
        "cfa_dagster.email.resources.AzureKeyVaultResource.get_client",
        side_effect=AzureError(
            "https://secret-vault.vault.azure.net/secrets/logic-app?sig=secret"
        ),
    ):
        with pytest.raises(
            RuntimeError,
            match="Unable to retrieve the Logic App email endpoint from Azure Key Vault",
        ) as exc_info:
            resource.send_notification(
                pipeline_name="pipeline",
                activity="activity",
                error_message="safe summary",
            )

    assert "secret-vault" not in str(exc_info.value)
    assert "sig=secret" not in str(exc_info.value)


def test_http_failure_does_not_expose_request_details():
    resource = LogicAppEmailResource(
        default_recipients=["developer@cdc.gov"],
        data_factory_name="test-pipeline",
    )

    with (
        patch(
            "cfa_dagster.email.resources.AzureKeyVaultResource.get_client",
            return_value=_key_vault_context(
                "https://logic-app.example?sig=secret"
            ),
        ),
        patch(
            "cfa_dagster.email.resources.requests.post",
            side_effect=requests.RequestException(
                "POST https://logic-app.example?sig=secret failed"
            ),
        ),
    ):
        with pytest.raises(
            RuntimeError, match="Logic App email request failed"
        ) as exc_info:
            resource.send_notification(
                pipeline_name="pipeline",
                activity="activity",
                error_message="safe summary",
            )

    assert "logic-app.example" not in str(exc_info.value)
    assert "sig=secret" not in str(exc_info.value)
