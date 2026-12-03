"""AKS step execution using Azure Identity rather than kubeconfig plugins."""

from dagster import Field, StringSource, executor
from dagster._core.definitions.executor_definition import (
    multiple_process_executor_requirements,
)
from dagster._core.executor.init import InitExecutorContext
from dagster_k8s.job import DagsterK8sJobConfig

from ..k8s.executor import (
    _K8S_EXECUTOR_CONFIG_SCHEMA,
    K8sStepHandler,
    _create_step_executor,
    _get_k8s_container_context,
)
from .auth import AKSConnection

_AKS_EXECUTOR_CONFIG_SCHEMA = {
    key: value
    for key, value in _K8S_EXECUTOR_CONFIG_SCHEMA.items()
    if key
    not in {
        "load_incluster_config",
        "kubeconfig_file",
        "enable_owner_references",
    }
}
_AKS_EXECUTOR_CONFIG_SCHEMA.update(
    {
        "cluster_name": Field(
            StringSource, default_value="myAKSAutomaticCluster"
        ),
        "job_namespace": Field(StringSource, default_value="dagster"),
        "dagster_home": Field(
            StringSource, default_value="/opt/dagster/dagster_home"
        ),
        "instance_config_map": Field(StringSource, is_required=False),
        "postgres_password_secret": Field(StringSource, is_required=False),
    }
)


@executor(
    name="aks_executor",
    config_schema=_AKS_EXECUTOR_CONFIG_SCHEMA,
    requirements=multiple_process_executor_requirements(),
)
def aks_executor(init_context: InitExecutorContext):
    """Launch step jobs on an Entra-enabled AKS cluster from any reachable host."""
    config = init_context.executor_config
    connection = AKSConnection(cluster_name=config["cluster_name"])
    try:
        instance_config_map = config.get("instance_config_map")
        handler = K8sStepHandler(
            image=config.get("job_image"),
            container_context=_get_k8s_container_context(config),
            load_incluster_config=False,
            kubeconfig_file=None,
            k8s_client_batch_api=connection.batch_api,
            k8s_client_core_api=connection.core_api,
            per_step_k8s_config=config.get("per_step_k8s_config", {}),
            job_config=DagsterK8sJobConfig(
                job_image=config.get("job_image"),
                dagster_home=config.get("dagster_home"),
                instance_config_map=config.get("instance_config_map"),
                postgres_password_secret=config.get(
                    "postgres_password_secret"
                ),
                volumes=[
                    {
                        "name": "dagster-instance",
                        "config_map": {"name": instance_config_map},
                    }
                ]
                if instance_config_map
                else [],
                volume_mounts=[
                    {
                        "name": "dagster-instance",
                        "mount_path": f"{config['dagster_home'].rstrip('/')}/dagster.yaml",
                        "sub_path": "dagster.yaml",
                        "read_only": True,
                    }
                ]
                if instance_config_map
                else [],
            ),
        )
        # Keep the connection (and its temporary CA file) alive with the handler.
        handler._aks_connection = connection
        return _create_step_executor(handler, config)
    except BaseException:
        connection.close()
        raise
