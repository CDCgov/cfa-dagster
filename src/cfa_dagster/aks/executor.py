"""AKS step execution using Azure Identity rather than kubeconfig plugins."""

from dagster import Field, StringSource, executor
from dagster._core.definitions.executor_definition import (
    multiple_process_executor_requirements,
)
from dagster._core.execution.retries import RetryMode
from dagster._core.execution.step_dependency_config import StepDependencyConfig
from dagster._core.executor.init import InitExecutorContext
from dagster._core.executor.step_delegating import StepDelegatingExecutor
from dagster_k8s import k8s_job_executor
from dagster_k8s.job import DagsterK8sJobConfig

from ..profiling import PROFILING_CONFIG_SCHEMA, ProfilingConfig
from ..utils import with_required_env_vars
from .auth import AKSConnection
from .step_handler import AKSStepHandler, _get_executor_container_context

_AKS_EXECUTOR_CONFIG_SCHEMA = {
    key: value
    for key, value in k8s_job_executor.config_schema.config_type.fields.items()
    if key
    not in {
        "load_incluster_config",
        "kubeconfig_file",
        "enable_owner_references",
        "postgres_password_secret",
    }
}
_AKS_EXECUTOR_CONFIG_SCHEMA.update(
    {
        **PROFILING_CONFIG_SCHEMA,
        "cluster_name": Field(
            StringSource, default_value="cfa-private-aks-automatic"
        ),
        "job_namespace": Field(StringSource, default_value="dagster"),
        # "postgres_password_secret": Field(StringSource, is_required=False),
    }
)


@executor(
    name="aks_executor",
    config_schema=_AKS_EXECUTOR_CONFIG_SCHEMA,
    requirements=multiple_process_executor_requirements(),
)
def aks_executor(init_context: InitExecutorContext):
    """Launch step jobs on an Entra-enabled AKS cluster from any reachable host."""
    config = dict(init_context.executor_config)
    config["env_vars"] = with_required_env_vars(config.get("env_vars", []))
    profiling = ProfilingConfig.from_config(config)
    connection = AKSConnection(cluster_name=config["cluster_name"])
    try:
        handler = AKSStepHandler(
            connection=connection,
            container_context=_get_executor_container_context(config),
            per_step_k8s_config=config.get("per_step_k8s_config", {}),
            profiling=profiling,
            job_config=DagsterK8sJobConfig(
                job_image=config.get("job_image"),
                postgres_password_secret=None,
                # postgres_password_secret=config.get(
                #     "postgres_password_secret"
                # ),
            ),
        )
        return StepDelegatingExecutor(
            handler,
            retries=RetryMode.from_config(config["retries"]),
            max_concurrent=config.get("max_concurrent"),
            tag_concurrency_limits=config.get("tag_concurrency_limits", []),
            should_verify_step=True,
            step_dependency_config=StepDependencyConfig.from_config(
                config.get("step_dependency_config")
            ),
        )
    except BaseException:
        connection.close()
        raise
