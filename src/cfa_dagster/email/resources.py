from collections.abc import Sequence

import requests
from azure.core.exceptions import AzureError
from dagster import ConfigurableResource

from ..azure_keyvault import KEY_VAULT_URL_CFA_PREDICT, AzureKeyVaultResource


class LogicAppEmailResource(ConfigurableResource):
    """Send generic email notifications through an Azure Logic App endpoint.

    Callers decide when to notify; this resource can be used from failure
    hooks, asset checks, assets, ops, schedules, sensors, or other Dagster
    code.
    """

    endpoint_secret_name: str = "CFA-County-RT-Logic-App-Email-URL"
    vault_url: str = KEY_VAULT_URL_CFA_PREDICT
    default_recipients: list[str]
    data_factory_name: str
    subject_prefix: str = "Azure CFA Notification"
    timeout_seconds: float = 30
    enabled: bool = True

    def _get_endpoint_url(self) -> str:
        key_vault = AzureKeyVaultResource(vault_url=self.vault_url)
        try:
            with key_vault.get_client() as secret_client:
                endpoint_url = secret_client.get_secret(
                    self.endpoint_secret_name
                ).value
        except AzureError:
            raise RuntimeError(
                "Unable to retrieve the Logic App email endpoint from "
                "Azure Key Vault"
            ) from None
        if not endpoint_url:
            raise ValueError(
                f"Azure Key Vault secret {self.endpoint_secret_name!r} is empty"
            )
        return endpoint_url

    def send_notification(
        self,
        *,
        pipeline_name: str,
        activity: str,
        error_message: str,
        recipients: Sequence[str] | None = None,
    ) -> None:
        """Send one notification, optionally overriding default recipients."""
        if not self.enabled:
            return

        recipient_source = (
            self.default_recipients if recipients is None else recipients
        )
        recipient_list = (
            [recipient_source]
            if isinstance(recipient_source, str)
            else list(recipient_source)
        )
        if not recipient_list:
            raise ValueError("At least one email recipient is required")

        payload = {
            "EmailTo": ";".join(recipient_list),
            "Subject": f"{self.subject_prefix} : {pipeline_name} : {activity}",
            "DataFactoryName": self.data_factory_name,
            "PipelineName": pipeline_name,
            "Activity": activity,
            "ErrorMessage": error_message,
        }
        endpoint_url = self._get_endpoint_url()
        try:
            response = requests.post(
                endpoint_url,
                json=payload,
                timeout=self.timeout_seconds,
            )
            response.raise_for_status()
        except requests.RequestException as exc:
            raise RuntimeError(
                f"Logic App email request failed ({type(exc).__name__})"
            ) from None
