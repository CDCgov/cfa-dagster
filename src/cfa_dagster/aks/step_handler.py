"""Launcher-independent configuration for Dagster's Kubernetes step handler."""

import logging
import time

from dagster._core.executor.step_delegating import StepHandlerContext
from dagster_k8s.client import (
    DEFAULT_WAIT_BETWEEN_ATTEMPTS,
    DagsterKubernetesClient,
)
from dagster_k8s.container_context import K8sContainerContext
from dagster_k8s.executor import K8sStepHandler
from dagster_k8s.job import (
    DagsterK8sJobConfig,
    UserDefinedDagsterK8sConfig,
    get_user_defined_k8s_config,
)
from kubernetes.client import V1Job

from ..profiling import (
    PROFILER_ASSET_KEY_ENV,
    PROFILER_SOURCE_ENV,
    PROFILER_SOURCE_PSUTIL,
    ProfilingConfig,
    get_profile_asset_observation_env,
    wrap_command_for_profiling,
)
from .auth import AKSConnection


def _get_executor_container_context(config: dict) -> K8sContainerContext:
    # Reuse Dagster's parser for the shared Kubernetes container settings.
    container_config = {
        key: config[key]
        for key in DagsterK8sJobConfig.config_type_job()
        if key != "job_image" and key in config
    }
    return K8sContainerContext.create_from_config(
        {
            "k8s": {
                **container_config,
                "namespace": config["job_namespace"],
                "run_k8s_config": config.get("step_k8s_config", {}),
            }
        }
    )


class _AKSContainerContext(K8sContainerContext):
    """Supply job configuration without reading it from the run launcher."""

    def __new__(
        cls, context: K8sContainerContext, job_config: DagsterK8sJobConfig
    ):
        instance = super().__new__(
            cls,
            namespace=context.namespace,
            run_k8s_config=context.run_k8s_config,
            server_k8s_config=context.server_k8s_config,
        )
        instance._job_config = job_config
        return instance

    def get_k8s_job_config(
        self, job_image, run_launcher
    ) -> DagsterK8sJobConfig:
        return self._job_config.with_image(
            job_image or self._job_config.job_image
        )


class _ProfiledAKSKubernetesClient(DagsterKubernetesClient):
    def __init__(self, connection: AKSConnection, profiling: ProfilingConfig):
        super().__init__(
            batch_api=connection.batch_api,
            core_api=connection.core_api,
            logger=logging.info,
            sleeper=time.sleep,
            timer=time.time,
        )
        self._profiling = profiling

    def create_namespaced_job_with_retries(
        self,
        body: V1Job,
        namespace: str,
        wait_time_between_attempts: float = DEFAULT_WAIT_BETWEEN_ATTEMPTS,
    ) -> None:
        if self._profiling.enabled:
            # Dagster puts the step worker before any user-defined sidecars.
            container = body.spec.template.spec.containers[0]
            container.args = wrap_command_for_profiling(
                list(container.args),
                self._profiling,
                track_step_status=any(
                    env.name == PROFILER_ASSET_KEY_ENV and env.value
                    for env in container.env
                ),
            )
        super().create_namespaced_job_with_retries(
            body=body,
            namespace=namespace,
            wait_time_between_attempts=wait_time_between_attempts,
        )


class AKSStepHandler(K8sStepHandler):
    """Reuse Dagster's job lifecycle with Azure-authenticated Kubernetes clients.

    Upstream currently loads kubeconfig even with client overrides and obtains
    job configuration from K8sRunLauncher. The adapted job client can also
    wrap the step command for profiling before submitting it.
    """

    def __init__(
        self,
        connection: AKSConnection,
        container_context: K8sContainerContext,
        job_config: DagsterK8sJobConfig,
        per_step_k8s_config: dict,
        profiling: ProfilingConfig | None = None,
    ):
        # Do not call the upstream constructor: it unconditionally loads auth
        # into Kubernetes' global configuration. Initialize its fields using
        # the isolated clients instead; tests cover these upstream dependencies.
        self._aks_connection = connection
        self._executor_image = job_config.job_image
        self._executor_container_context = container_context
        self._job_config = job_config
        self._per_step_k8s_config = per_step_k8s_config
        self._kubeconfig_file = None
        self._enable_owner_references = False
        self._profiling = profiling or ProfilingConfig()
        self._api_client = _ProfiledAKSKubernetesClient(
            connection, self._profiling
        )

    def _get_container_context(
        self, step_handler_context: StepHandlerContext
    ) -> K8sContainerContext:
        step_key = self._get_step_key(step_handler_context)
        context = K8sContainerContext.create_for_run(
            step_handler_context.dagster_run,
            run_launcher=None,
            include_run_tags=False,
        ).merge(self._executor_container_context)
        step_config = get_user_defined_k8s_config(
            step_handler_context.step_tags[step_key]
        )
        step_context = step_handler_context.get_step_context(step_key)
        op_name = step_context.step.op_name
        op_config = UserDefinedDagsterK8sConfig.from_dict(
            self._per_step_k8s_config.get(op_name, {})
        )
        context = context.merge(
            K8sContainerContext(run_k8s_config=step_config)
        ).merge(K8sContainerContext(run_k8s_config=op_config))
        # Workload Identity requires this on the Pod, even when user-provided
        # configuration overrides other labels. Apply it last to both Job/Pod.
        context = context.merge(
            K8sContainerContext(labels={"azure.workload.identity/use": "true"})
        )
        if self._profiling.enabled:
            profile_env = {
                PROFILER_SOURCE_ENV: PROFILER_SOURCE_PSUTIL,
                **get_profile_asset_observation_env(step_context),
            }
            context = context.merge(
                K8sContainerContext(
                    run_k8s_config=UserDefinedDagsterK8sConfig(
                        container_config={
                            "env": [
                                {"name": name, "value": value}
                                for name, value in profile_env.items()
                            ]
                        }
                    )
                )
            )
        return _AKSContainerContext(context, self._job_config)
