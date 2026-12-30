import hashlib
import logging
import os
import re
import shlex
import sys
import uuid
from collections.abc import Iterator
from typing import TYPE_CHECKING, cast

import dagster._check as check
from azure.batch import BatchClient
from azure.batch import models as batch_models
from azure.core.exceptions import HttpResponseError
from azure.identity import DefaultAzureCredential
from dagster import Field, Permissive, StringSource, executor
from dagster._core.definitions.executor_definition import (
    multiple_process_executor_requirements,
)
from dagster._core.events import DagsterEvent, EngineEventData
from dagster._core.execution.plan.objects import StepFailureData
from dagster._core.execution.retries import RetryMode
from dagster._core.executor.base import Executor
from dagster._core.executor.init import InitExecutorContext
from dagster._core.executor.step_delegating import StepDelegatingExecutor
from dagster._core.executor.step_delegating.step_handler.base import (
    CheckStepHealthResult,
    StepHandler,
    StepHandlerContext,
)
from dagster._core.utils import parse_env_var
from dagster._utils.error import serializable_error_info_from_exc_info
from dagster._utils.merger import merge_dicts
from dagster_docker import docker_executor as base_docker_executor
from dagster_docker.container_context import DockerContainerContext
from dagster_docker.utils import (
    validate_docker_config,
    validate_docker_image,
)

from cfa_dagster.profiling import (
    PROFILING_CONFIG_SCHEMA,
    ProfilingConfig,
    get_profile_asset_observation_env,
    wrap_command_for_profiling,
)
from cfa_dagster.utils import get_subscription_id, require_dagster_user

from ..utils import get_run_timestamp

log = logging.getLogger(__name__)

if TYPE_CHECKING:
    from dagster._core.origin import JobPythonOrigin


@executor(
    name="azure_batch",
    config_schema=merge_dicts(
        base_docker_executor.config_schema.config_type.fields,
        {
            "pool_name": Field(
                StringSource,
                is_required=True,
                description="The name of the Azure Batch Pool.",
            ),
            "container_kwargs": Field(
                Permissive(
                    {
                        "working_dir": Field(
                            StringSource,
                            is_required=True,
                            description="Path to the working directory. Must match the WORKDIR in your Dockerfile",
                        )
                    }
                ),
                is_required=True,
                description=(
                    "key-value pairs that can be passed into containers.create. See "
                    "https://docker-py.readthedocs.io/en/stable/containers.html for the full list "
                    "of available options."
                ),
            ),
            **PROFILING_CONFIG_SCHEMA,
        },
    ),
    requirements=multiple_process_executor_requirements(),
)
def azure_batch_executor(
    init_context: InitExecutorContext,
) -> Executor:
    """Executor which launches steps as Azure Batch tasks.

    To use the `azure_batch_executor`, set it as the `executor_def` when defining a job:

    .. code-block:: python
        some_job = dg.define_asset_job(
            name="some_job",
            executor_def=azure_container_app_job_executor,
            ..
        )

    Then you can configure the executor with run config as follows:

    .. code-block:: YAML

        execution:
          config:
            pool_name: ...
            image: ...
            env_vars: ...
            container_kwargs: ...

    """
    config = init_context.executor_config
    image = check.opt_str_elem(config, "image")
    registry = check.opt_dict_elem(config, "registry", key_type=str)
    env_vars = check.opt_list_elem(config, "env_vars", of_type=str)
    network = check.opt_str_elem(config, "network")
    networks = check.opt_list_elem(config, "networks", of_type=str)
    container_kwargs = check.opt_dict_elem(
        config, "container_kwargs", key_type=str
    )
    working_dir = container_kwargs.get("working_dir")
    if not working_dir:
        raise ValueError(
            "Missing property 'container_kwargs.working_dir' "
            "is required and must match your Dockerfile WORKDIR"
        )
    retries = check.dict_elem(config, "retries", key_type=str)
    max_concurrent = check.opt_int_elem(config, "max_concurrent")
    tag_concurrency_limits = check.opt_list_elem(
        config, "tag_concurrency_limits"
    )
    profiling = ProfilingConfig.from_config(config)

    # propagate user & dev env vars
    require_dagster_user()
    req_vars = [
        "DAGSTER_USER",
        "CFA_DAGSTER_ENV",
        "DAGSTER_IS_DEV_CLI",
        "CFA_DG_PG_HOSTNAME",
        "CFA_DG_PG_USERNAME",
        "CFA_DG_PG_PASSWORD",
    ]
    for env_var in req_vars:
        if os.getenv(env_var) and env_var not in env_vars:
            env_vars.append(env_var)

    validate_docker_config(network, networks, container_kwargs)

    if network and not networks:
        networks = [network]

    container_context = DockerContainerContext(
        registry=registry,
        env_vars=env_vars,
        networks=networks or [],
        container_kwargs=container_kwargs,
    )

    pool_name = check.opt_str_elem(config, "pool_name")

    return StepDelegatingExecutor(
        AzureBatchStepHandler(image, container_context, pool_name, profiling),
        retries=check.not_none(RetryMode.from_config(retries)),
        max_concurrent=max_concurrent,
        tag_concurrency_limits=tag_concurrency_limits,
    )


class AzureBatchStepHandler(StepHandler):
    def __init__(
        self,
        image: str | None,
        container_context: DockerContainerContext,
        pool_name: str | None,
        profiling: ProfilingConfig,
    ):
        super().__init__()
        # self._pool_id = "cfa-dagster"
        self._pool_id = pool_name
        log.debug(f"Launching a new {self.name}")
        credential = DefaultAzureCredential()

        batch_url = "https://cfaprdba.eastus.batch.azure.com"

        self._subscription_id = get_subscription_id(credential)

        self._batch_client = BatchClient(
            endpoint=batch_url, credential=credential
        )

        self._image = check.opt_str_param(image, "image")
        self._container_context = check.inst_param(
            container_context, "container_context", DockerContainerContext
        )
        self._profiling = profiling

    def _get_image(self, step_handler_context: StepHandlerContext):
        step_key = self._get_step_key(step_handler_context)
        step_context = step_handler_context.get_step_context(step_key)
        image = (
            step_context.run_config.get("ops", {})
            .get(step_key, {})
            .get("config", {})
            .get("image")
        )
        if not image:
            image = self._image

        if not image:
            image = cast(
                "JobPythonOrigin",
                step_handler_context.dagster_run.job_code_origin,
            ).repository_origin.container_image

        if not image:
            raise RuntimeError(
                "No docker image specified by the executor, run config, or code location"
            )

        return image

    def _get_docker_container_context(
        self, step_handler_context: StepHandlerContext
    ):
        from dagster_docker.docker_run_launcher import DockerRunLauncher

        run_launcher = step_handler_context.instance.run_launcher
        run_target = DockerContainerContext.create_for_run(
            step_handler_context.dagster_run,
            run_launcher
            if isinstance(run_launcher, DockerRunLauncher)
            else None,
        )

        merged_container_context = run_target.merge(self._container_context)

        validate_docker_config(
            network=None,
            networks=merged_container_context.networks,
            container_kwargs=merged_container_context.container_kwargs,
        )

        return merged_container_context

    @property
    def name(self) -> str:
        return "AzureBatchStepHandler"

    def _get_step_key(self, step_handler_context: StepHandlerContext) -> str:
        check.not_none(
            step_handler_context.execute_step_args.step_keys_to_execute
        )
        step_keys_to_execute = cast(
            "list[str]",
            step_handler_context.execute_step_args.step_keys_to_execute,
        )
        assert len(step_keys_to_execute) == 1, (
            "Launching/Terminating multiple steps is not currently supported"
        )
        return step_keys_to_execute[0]

    def _get_job_id(self, step_handler_context: StepHandlerContext):
        """
        Creates a unique job id for Azure Batch

        The job id is a uuidv5 generated based on the DAGSTER_USER env
        variable, the pool_id, the code location name, and the hour the run was created.

        This ensures tasks are logically grouped into jobs without running into
        the max active job limit imposed by Batch. Since the job id is scoped to
        the run creation hour, jobs without active tasks can safely be cleaned up by a
        background process.
        """
        run = step_handler_context.dagster_run

        if run.remote_job_origin is not None:
            location_name = run.remote_job_origin.repository_origin.code_location_origin.location_name
        else:
            location_name = run.job_name
        dagster_user = require_dagster_user()

        run_creation_hour = None
        try:
            run_creation_hour = get_run_timestamp(run).strftime("%Y-%m-%dT%H")
        except (ValueError, KeyError):
            log.debug(
                "Failed to capture run_creation_hour from tags, falling back to run_record"
            )
        if not run_creation_hour:
            run_record = step_handler_context.instance.get_run_record_by_id(
                run.run_id
            )
            if not run_record:
                raise RuntimeError(f"No run record for run id: {run.run_id}")
            run_creation_hour = run_record.create_timestamp.strftime(
                "%Y-%m-%dT%H"
            )

        log.debug(f"dagster_user: '{dagster_user}'")
        log.debug(f"pool_id: '{self._pool_id}'")
        log.debug(f"location_name: '{location_name}'")
        log.debug(f"run_creation_hour: '{run_creation_hour}'")
        base_id = uuid.uuid5(
            uuid.NAMESPACE_DNS,
            f"{dagster_user}:{self._pool_id}:{location_name}:{run_creation_hour}",
        )

        return f"dagster-{base_id}"

    def _clamp_with_hash(self, value: str, max_len: int) -> str:
        if len(value) <= max_len:
            return value

        # Reserve 6 chars for hash + "-"
        hash_len = 6
        keep_len = max_len - hash_len - 1
        digest = hashlib.sha1(value.encode()).hexdigest()[:hash_len]
        return f"{value[:keep_len]}-{digest}"

    def _get_task_id(self, step_handler_context: StepHandlerContext) -> str:
        MAX_ID_LEN = 64  # max length of azure batch task id
        PREFIX = "dg-"
        SHORT_RUN_ID_LEN = 8
        run = step_handler_context.dagster_run

        short_run_id = run.run_id.split("-", 1)[0]  # always 8 chars

        # batch tasks only allow alphanumeric, hyphen, underscore
        regex_batch_task = r"[^0-9A-Za-z]+"

        step_key = self._get_step_key(step_handler_context)
        step_key = re.sub(regex_batch_task, "_", step_key)

        partition_key = run.tags.get("dagster/partition") or ""
        if partition_key:
            partition_key = re.sub(regex_batch_task, "_", partition_key)

        if step_handler_context.execute_step_args.known_state:
            retry_count = step_handler_context.execute_step_args.known_state.get_retry_state().get_attempt_count(
                step_key
            )
        else:
            retry_count = 0

        retry_str = str(retry_count)

        # ---- budget calculation ----
        fixed_len = (
            len(PREFIX) + SHORT_RUN_ID_LEN + len(retry_str) + 3
            if partition_key
            else 2  # separators: step-part-run-retry
        )

        remaining = MAX_ID_LEN - fixed_len
        if remaining <= 0:
            raise ValueError("Fixed ID components exceed max length")

        # split remaining budget evenly
        step_budget = remaining // 2
        part_budget = remaining - step_budget

        step_key = self._clamp_with_hash(step_key, step_budget)
        if partition_key:
            partition_key = self._clamp_with_hash(partition_key, part_budget)

        # ---- final assembly ----
        if partition_key:
            return f"{PREFIX}{step_key}-{partition_key}-{short_run_id}-{retry_str}"
        else:
            return f"{PREFIX}{step_key}-{short_run_id}-{retry_str}"

    def _get_or_create_job(self, batch_client, job_id: str, pool_id: str):
        pool_info = batch_models.BatchPoolInfo(pool_id=pool_id)

        job = batch_models.BatchJobCreateOptions(
            id=job_id,
            pool_info=pool_info,
        )

        try:
            batch_client.create_job(job=job)
            log.info(f"Created Batch job {job_id}")
            return batch_client.get_job(job_id=job_id)

        except HttpResponseError as err:
            if err.error.code != "JobExists":
                raise

            # Job was created by another thread/process
            log.debug(f"Batch job {job_id} already exists")

            existing_job = batch_client.get_job(job_id=job_id)

            # Should never happen since pool_id is factored into job_id hash
            if existing_job.pool_info.pool_id != pool_id:
                raise RuntimeError(
                    f"Batch job {job_id} exists but is bound to pool "
                    f"{existing_job.pool_info.pool_id}, expected {pool_id}"
                )

            return existing_job

    def launch_step(
        self, step_handler_context: StepHandlerContext
    ) -> Iterator[DagsterEvent]:
        container_context = self._get_docker_container_context(
            step_handler_context
        )
        step_image = self._get_image(step_handler_context)
        validate_docker_image(step_image)
        step_key = self._get_step_key(step_handler_context)
        step_context = step_handler_context.get_step_context(step_key)
        execute_step_args = step_handler_context.execute_step_args

        job_id = self._get_job_id(step_handler_context)
        log.debug(f"job_id: '{job_id}'")

        self._get_or_create_job(self._batch_client, job_id, self._pool_id)

        env_vars = dict(
            [parse_env_var(env_var) for env_var in container_context.env_vars]
        )
        env_vars["DAGSTER_RUN_JOB_NAME"] = (
            step_handler_context.dagster_run.job_name
        )
        env_vars["DAGSTER_RUN_ID"] = step_handler_context.dagster_run.run_id
        env_vars["DAGSTER_RUN_STEP_KEY"] = step_key
        asset_observation_env = get_profile_asset_observation_env(step_context)
        env_vars.update(asset_observation_env)

        # Update env_vars with the command args
        # instead of sending them as a serialized namedtuple in the command directly
        env_vars.update(
            {
                setting["name"]: setting["value"]
                for setting in execute_step_args.get_command_env()
            }
        )
        # Skipping the serialized namedtuple prevents commandLine space errors
        raw_command_args = execute_step_args.get_command_args(
            # skip_serialized_namedtuple=True
            skip_serialized_namedtuple=False
        )

        raw_command = wrap_command_for_profiling(
            command=raw_command_args,
            profiling=self._profiling,
            track_step_status=bool(asset_observation_env),
        )
        # Prepares the command for shells
        command = shlex.join(raw_command)

        resource_group_name = "ext-edav-cfa-network-prd"
        user_assigned_identity_name = "ext-edav-cfa-batch-account"
        resource_id = f"/subscriptions/{self._subscription_id}/resourceGroups/{resource_group_name}/providers/Microsoft.ManagedIdentity/userAssignedIdentities/{user_assigned_identity_name}"

        container_registry = batch_models.ContainerRegistryReference(
            registry_server="cfaprdbatchcr.azurecr.io",
            identity_reference=batch_models.BatchNodeIdentityReference(
                resource_id=resource_id
            ),
        )

        volumes = container_context.container_kwargs.get("volumes", [])
        mount_options = ""
        for volume in volumes:
            source, target = volume.split(":", 1)
            mount_options += f" --mount type=bind,source=$AZ_BATCH_NODE_MOUNTS_DIR/{source},target={target}"

        workdir = container_context.container_kwargs.get(
            "working_dir", "/app"
        )  # TODO: validate this

        container_settings = batch_models.BatchTaskContainerSettings(
            image_name=step_image,
            container_run_options=f"--rm --workdir {workdir} {mount_options}",
            registry=container_registry,
        )

        # Run task as admin to be able to read/write to mounted drives
        user_identity = batch_models.UserIdentity(
            auto_user=batch_models.AutoUserSpecification(
                scope=batch_models.AutoUserScope.pool,
                elevation_level=batch_models.ElevationLevel.admin,
            )
        )
        task_id = self._get_task_id(step_handler_context)
        error_trigger_test = (
            "&& echo " + 999999 * "x"
        )  # make sure this will break every time.
        task = batch_models.BatchTaskCreateOptions(
            id=task_id,
            # command_line=command,
            command_line=command + " " + error_trigger_test,
            container_settings=container_settings,
            environment_settings=[
                {"name": k, "value": v} for k, v in env_vars.items()
            ],
            user_identity=user_identity,
        )

        task_metadata = {
            "Azure Batch Task ID": task_id,
            "Azure Batch Job ID": job_id,
            "Azure Batch Pool ID": self._pool_id,
        }
        yield DagsterEvent.step_worker_starting(
            step_context,
            message=f'Submitting Azure Batch task {task_id} for step "{step_key}".',
            metadata=task_metadata,
        )

        launch_metadata = {
            **task_metadata,
            "operation": "create_task",
            "length_of_command": len(task.command_line),
            "command": command,
            "env_vars": {
                name: "[REDACTED]" if name == "CFA_DG_PG_PASSWORD" else value
                for name, value in env_vars.items()
            },
        }
        try:
            status_code = self._batch_client.create_task(
                job_id=job_id,
                task=task,
                cls=lambda response, _, __: response.http_response.status_code,
            )
        except Exception as err:
            error_info = serializable_error_info_from_exc_info(sys.exc_info())
            batch_error = getattr(err, "error", None)
            error_metadata = {
                **launch_metadata,
                "status_code": getattr(err, "status_code", None),
                "error_code": getattr(batch_error, "code", None),
            }
            yield DagsterEvent.engine_event(
                step_context,
                message=(
                    f"Failed to submit Azure Batch task {task_id} "
                    f'in job {job_id} for step "{step_key}".'
                ),
                event_specific_data=EngineEventData(
                    error=error_info,
                    metadata=error_metadata,
                ),
            )
            yield DagsterEvent.step_failure_event(
                step_context=step_context,
                step_failure_data=StepFailureData(
                    error=error_info, user_failure_data=None
                ),
            )
            raise

        # The worker reports STEP_WORKER_STARTED and STEP_SUCCESS itself.
        yield DagsterEvent.engine_event(
            step_context,
            message=f"Submitted Azure Batch task {task_id} in job {job_id}.",
            event_specific_data=EngineEventData(
                metadata={**launch_metadata, "status_code": status_code}
            ),
        )

    def check_step_health(
        self, step_handler_context: StepHandlerContext
    ) -> CheckStepHealthResult:
        job_id = self._get_job_id(step_handler_context)
        task_id = self._get_task_id(step_handler_context)

        try:
            task = self._batch_client.get_task(job_id=job_id, task_id=task_id)

            # --- Check for explicit task failure info ---
            failure_details = None
            if task.execution_info and task.execution_info.failure_info:
                fi = task.execution_info.failure_info
                failure_details = f"{fi.category}: {fi.code} - {fi.message}"

            # --- State handling ---
            if task.state in ("active", "preparing", "running"):
                return CheckStepHealthResult.healthy()

            elif task.state == "completed":
                exit_code = task.execution_info.exit_code

                if exit_code == 0 and not failure_details:
                    return CheckStepHealthResult.healthy()

                # Build detailed failure message
                reasons = [
                    f"Azure Batch task {task_id} in job {job_id} failed."
                ]

                if exit_code is not None:
                    reasons.append(f"Exit code: {exit_code}")

                if failure_details:
                    reasons.append(f"Task failure: {failure_details}")

                return CheckStepHealthResult.unhealthy(
                    reason=" | ".join(reasons)
                )

            else:
                return CheckStepHealthResult.unhealthy(
                    reason=(
                        f"Azure Batch task {task_id} in job {job_id} "
                        f"has unexpected state {task.state}."
                    )
                )

        except HttpResponseError as err:
            return CheckStepHealthResult.unhealthy(
                reason=f"Error checking Azure Batch task status: {err}"
            )

    def _check_step_health(
        self, step_handler_context: StepHandlerContext
    ) -> CheckStepHealthResult:
        job_id = self._get_job_id(step_handler_context)
        task_id = self._get_task_id(step_handler_context)

        try:
            task = self._batch_client.get_task(job_id=job_id, task_id=task_id)
            if task.state in ("active", "preparing", "running"):
                return CheckStepHealthResult.healthy()
            elif task.state == "completed":
                if task.execution_info.exit_code == 0:
                    return CheckStepHealthResult.healthy()  # Consider it healthy and let the framework handle completion
                else:
                    return CheckStepHealthResult.unhealthy(
                        reason=f"Azure Batch task {task_id} in job {job_id} failed with exit code {task.execution_info.exit_code}."
                    )
            else:
                return CheckStepHealthResult.unhealthy(
                    reason=f"Azure Batch task {task_id} in job {job_id} has unexpected state {task.state}."
                )
        except HttpResponseError as err:
            return CheckStepHealthResult.unhealthy(
                reason=f"Error checking Azure Batch task status: {err}"
            )

    def terminate_step(
        self, step_handler_context: StepHandlerContext
    ) -> Iterator[DagsterEvent]:
        step_key = self._get_step_key(step_handler_context)
        step_context = step_handler_context.get_step_context(step_key)
        job_id = self._get_job_id(step_handler_context)
        task_id = self._get_task_id(step_handler_context)

        # Engine event #1 announces the attempt to terminate
        yield DagsterEvent.engine_event(
            step_context,
            message=(
                f"Terminating Azure Batch task {task_id} "
                f'in job {job_id} for step "{step_key}".'
            ),
            event_specific_data=EngineEventData(),
        )

        try:
            status_code = self._batch_client.terminate_task(
                job_id=job_id,
                task_id=task_id,
                cls=lambda response, _, __: response.http_response.status_code,
            )
        except Exception as err:
            batch_error = getattr(err, "error", None)
            error_metadata = {
                "status_code": getattr(err, "status_code", None),
                "error_code": getattr(batch_error, "code", None),
            }
            
            if isinstance(err, HttpResponseError) and err.status_code == 404:
                error_code = error_metadata["error_code"]
                detail = f" ({error_code})" if error_code else ""

                # Always warn about a 404 error in yellow, in the dagster gui
                step_context.log.warning(
                    f"Azure Batch returned HTTP 404 {detail} while terminating "
                    f'task {task_id} in job {job_id} for step "{step_key}".'
                )

                # A failed launch may never have created the task.
                if error_code == "TaskNotFound":

                    # TaskNotFound Engine event - TaskNotFound is very common, so log that
                    yield DagsterEvent.engine_event(
                        step_context,
                        message=(
                            f"Azure Batch task {task_id} in job {job_id} "
                            "does not exist; nothing to terminate."
                        ),
                        event_specific_data=EngineEventData(
                            metadata=error_metadata
                        ),
                    )
                    return

            # Generic Failure Engine Event - generic failures to terminate.
            else: 
                yield DagsterEvent.engine_event(
                    step_context,
                    message=(
                        f"Failed to terminate Azure Batch task {task_id} "
                        f'in job {job_id} for step "{step_key}".'
                    ),
                    event_specific_data=EngineEventData(
                        error=serializable_error_info_from_exc_info(
                            sys.exc_info()
                        ),
                        metadata=error_metadata,
                    ),
                )
                return

        # Success Engine Event
        yield DagsterEvent.engine_event(
            step_context,
            message=(
                "Azure Batch accepted the termination request for task "
                f"{task_id} in job {job_id}."
            ),
            event_specific_data=EngineEventData(
                metadata={"status_code": status_code}
            ),
        )
