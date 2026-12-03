"""Azure Identity authentication for isolated AKS Kubernetes clients."""

import base64
import threading
import time
import weakref
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml
from azure.identity import DefaultAzureCredential
from azure.mgmt.containerservice import ContainerServiceClient
from dagster_k8s.client import PatchedApiClient
from kubernetes.client import BatchV1Api, Configuration, CoreV1Api

from ..utils import get_subscription_id

AZURE_RESOURCE_GROUP = (
    "aks-auto-rg"  # TODO: remove this once the private cluster is deployed
)


def _connection_details(kubeconfig: dict) -> tuple[dict, dict]:
    """Select the active context without loading or executing its auth plugin."""
    context = next(
        (
            entry["context"]
            for entry in kubeconfig.get("contexts", [])
            if entry["name"] == kubeconfig.get("current-context")
        ),
        None,
    )
    if context is None:
        raise ValueError("AKS user kubeconfig has no active context")
    cluster = next(
        (
            entry["cluster"]
            for entry in kubeconfig.get("clusters", [])
            if entry["name"] == context["cluster"]
        ),
        None,
    )
    user = next(
        (
            entry["user"]
            for entry in kubeconfig.get("users", [])
            if entry["name"] == context["user"]
        ),
        None,
    )
    if cluster is None or user is None:
        raise ValueError("AKS user kubeconfig is missing its cluster or user")
    return cluster, user


def _token_scope(user: dict) -> str:
    args = user.get("exec", {}).get("args", [])
    server_id = None
    for index, arg in enumerate(args):
        if arg == "--server-id" and index + 1 < len(args):
            server_id = args[index + 1]
            break
        if arg.startswith("--server-id="):
            server_id = arg.split("=", 1)[1]
            break
    if not server_id:
        server_id = (
            user.get("auth-provider", {}).get("config", {}).get("apiserver-id")
        )
    if not server_id:
        raise ValueError(
            "AKS user kubeconfig does not identify an Entra server audience; "
            "use an Entra-enabled AKS cluster"
        )
    return f"{server_id.removeprefix('spn:').rstrip('/')}/.default"


class AKSConnection:
    """Own the credential, TLS certificate, and Kubernetes client for a cluster.

    No kubeconfig is loaded into Kubernetes' global configuration. Only the
    endpoint, CA, and token audience from Azure's user kubeconfig are used.
    """

    def __init__(self, cluster_name: str):
        with ExitStack() as resources:
            credential = resources.enter_context(DefaultAzureCredential())
            subscription_id = get_subscription_id(credential)
            with ContainerServiceClient(credential, subscription_id) as arm:
                result = arm.managed_clusters.list_cluster_user_credentials(
                    AZURE_RESOURCE_GROUP, cluster_name, format="exec"
                )
            if not result.kubeconfigs:
                raise ValueError("Azure returned no user kubeconfig for AKS")
            kubeconfig = yaml.safe_load(result.kubeconfigs[0].value)
            cluster, user = _connection_details(kubeconfig)
            scope = _token_scope(user)
            if not cluster.get("server", "").startswith("https://"):
                raise ValueError("AKS API endpoint must use HTTPS")
            if not cluster.get("certificate-authority-data"):
                raise ValueError("AKS user kubeconfig has no CA certificate")

            ca_dir = resources.enter_context(
                TemporaryDirectory(prefix="cfa-aks-")
            )
            ca_path = Path(ca_dir) / "ca.crt"
            ca_path.write_bytes(
                base64.b64decode(
                    cluster["certificate-authority-data"], validate=True
                )
            )
            config = Configuration()
            config.host = cluster["server"]
            config.ssl_ca_cert = str(ca_path)
            config.verify_ssl = True
            config.api_key_prefix["authorization"] = "Bearer"
            token = None
            lock = threading.Lock()

            def refresh_token(configuration):
                nonlocal token
                with lock:
                    if token is None or token.expires_on <= time.time() + 300:
                        token = credential.get_token(scope)
                    configuration.api_key["authorization"] = token.token

            config.refresh_api_key_hook = refresh_token
            # Kubernetes only enables bearer auth when this token key exists;
            # without it, requests skip the refresh hook and omit the header.
            refresh_token(config)
            self.api_client = resources.enter_context(PatchedApiClient(config))
            resources.callback(self.api_client.rest_client.pool_manager.clear)
            self.batch_api = BatchV1Api(self.api_client)
            self.core_api = CoreV1Api(self.api_client)
            # The callback owns resources, but does not retain this connection.
            self._finalizer = weakref.finalize(self, resources.pop_all().close)

    def close(self):
        """Release HTTP sessions, credentials, and temporary CA data."""
        self._finalizer()
