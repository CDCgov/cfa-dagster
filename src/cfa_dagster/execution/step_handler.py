import json
import logging
import os
import subprocess
from collections.abc import Iterator
from copy import deepcopy
from typing import cast

import dagster._check as check
from dagster import (
    DagsterEvent,
    ExecutorDefinition,
    InitExecutorContext,
    in_process_executor,
    multiprocess_executor,
)
from dagster._core.events import EngineEventData
from dagster._core.executor.step_delegating import (
    CheckStepHealthResult,
    StepDelegatingExecutor,
    StepHandler,
    StepHandlerContext,
)

# used via globals()[executor_class_name]
# ruff: noqa: F401
from ..aks import aks_executor
from ..azure_batch import azure_batch_executor
from ..azure_container_app_job import azure_container_app_job_executor
from ..azure_container_instance import azure_container_instance_executor
from ..docker import docker_executor

# ruff: noqa: F401
from ..k8s.executor import k8s_job_executor

# using relative import to avoid circular dependency
from ..profiling import (
    PROFILER_ASSET_KEY_ENV,
    PROFILER_SOURCE_ENV,
    PROFILER_SOURCE_PSUTIL,
    ProfilingConfig,
    get_profile_asset_observation_env,
    wrap_command_for_profiling,
)
from ..utils import require_dagster_user
from .utils import (
    ExecutionConfig,
)

log = logging.getLogger(__name__)


class SynchronousStepHandler(StepHandler):
    """
    Executes steps one at a time by blocking until each subprocess completes.
    Unlike SubprocessStepHandler, this runs steps synchronously so the next
    step cannot start until this one finishes — useful for lightweight ops
    that should not incur container spin-up cost but also should
    not run concurrently with their dependents.
    """

    def __init__(self, profiling: ProfilingConfig | None = None):
        self._profiling = profiling or ProfilingConfig()

    @property
    def name(self) -> str:
        return "SynchronousStepHandler"

    def _get_env(
        self, step_handler_context: StepHandlerContext
    ) -> dict[str, str]:
        step_key = step_handler_context.execute_step_args.step_keys_to_execute[
            0
        ]
        step_context = step_handler_context.get_step_context(step_key)
        asset_observation_env = get_profile_asset_observation_env(step_context)
        return {
            **os.environ,
            "DAGSTER_RUN_JOB_NAME": step_handler_context.dagster_run.job_name,
            "DAGSTER_RUN_ID": step_handler_context.dagster_run.run_id,
            "DAGSTER_RUN_STEP_KEY": step_key,
            PROFILER_SOURCE_ENV: PROFILER_SOURCE_PSUTIL,
            **asset_observation_env,
        }

    def launch_step(
        self, step_handler_context: StepHandlerContext
    ) -> Iterator[DagsterEvent]:
        step_key = step_handler_context.execute_step_args.step_keys_to_execute[
            0
        ]
        step_context = step_handler_context.get_step_context(step_key)

        yield DagsterEvent.step_worker_starting(
            step_context,
            message=f"Running synchronous subprocess for {step_key}",
            metadata={},
        )

        env = self._get_env(step_handler_context)
        command = wrap_command_for_profiling(
            step_handler_context.execute_step_args.get_command_args(),
            self._profiling,
            track_step_status=PROFILER_ASSET_KEY_ENV in env,
        )
        result = subprocess.run(command, env=env, check=False)

        if result.returncode != 0:
            raise RuntimeError(
                f"Synchronous step {step_key} failed with return code {result.returncode}"
            )

    def check_step_health(
        self, step_handler_context: StepHandlerContext
    ) -> CheckStepHealthResult:
        # launch_step blocks until completion so by the time this is called
        # the step is always done
        return CheckStepHealthResult.healthy()

    def terminate_step(
        self, step_handler_context: StepHandlerContext
    ) -> Iterator[DagsterEvent]:
        # Can't terminate a blocking subprocess after launch_step has returned
        return iter([])


class SubprocessStepHandler(StepHandler):
    """
    Executes each step in a subprocess.
    Supports the same config as multiprocess_executor.
    Note: tag_concurrency_limits is not supported — it is implemented at the
    StepDelegatingExecutor level and cannot be enforced per StepHandler.
    """

    def __init__(self, profiling: ProfilingConfig | None = None):
        self._processes: dict[str, subprocess.Popen] = {}
        self._profiling = profiling or ProfilingConfig()

    @property
    def name(self) -> str:
        return "SubprocessStepHandler"

    def launch_step(
        self, step_handler_context: StepHandlerContext
    ) -> Iterator[DagsterEvent]:
        step_key = step_handler_context.execute_step_args.step_keys_to_execute[
            0
        ]
        step_context = step_handler_context.get_step_context(step_key)

        yield DagsterEvent.step_worker_starting(
            step_context,
            message=f"Launching subprocess for {step_key}",
            metadata={},
        )

        env = {
            **os.environ,
            "DAGSTER_RUN_JOB_NAME": step_handler_context.dagster_run.job_name,
            "DAGSTER_RUN_ID": step_handler_context.dagster_run.run_id,
            "DAGSTER_RUN_STEP_KEY": step_key,
            PROFILER_SOURCE_ENV: PROFILER_SOURCE_PSUTIL,
        }
        asset_observation_env = get_profile_asset_observation_env(step_context)
        env.update(asset_observation_env)
        command = wrap_command_for_profiling(
            step_handler_context.execute_step_args.get_command_args(),
            self._profiling,
            track_step_status=bool(asset_observation_env),
        )
        process = subprocess.Popen(command, env=env)
        self._processes[step_key] = process

    def check_step_health(
        self, step_handler_context: StepHandlerContext
    ) -> CheckStepHealthResult:
        step_key = step_handler_context.execute_step_args.step_keys_to_execute[
            0
        ]
        process = self._processes.get(step_key)
        if process is None or process.poll() is None:
            return CheckStepHealthResult.healthy()
        if process.returncode != 0:
            return CheckStepHealthResult.unhealthy(
                reason=f"Subprocess for {step_key} exited with code {process.returncode}"
            )
        return CheckStepHealthResult.healthy()

    def terminate_step(
        self, step_handler_context: StepHandlerContext
    ) -> Iterator[DagsterEvent]:
        step_key = step_handler_context.execute_step_args.step_keys_to_execute[
            0
        ]
        process = self._processes.pop(step_key, None)
        if process and process.poll() is None:
            process.terminate()
        return iter([])


def create_executor_step_handler(
    init_context: InitExecutorContext,
    execution_config: ExecutionConfig,
) -> StepDelegatingExecutor:
    executor_class_name = execution_config.executor.class_name
    executor_config = deepcopy(execution_config.executor.config)
    profiling = ProfilingConfig.from_config(executor_config)

    try:
        executor_class: ExecutorDefinition = globals()[executor_class_name]
    except KeyError:
        raise RuntimeError(
            f"Invalid executor class specified: '{executor_class_name}'. "
        )

    if executor_class_name == in_process_executor.__name__:
        return SynchronousStepHandler(profiling)
    if executor_class_name == multiprocess_executor.__name__:
        return SubprocessStepHandler(profiling)

    env_vars = executor_config.get("env_vars", [])
    log.debug(f"env_vars before req: '{env_vars}'")
    # Need to check if env vars are present first or
    # each run will append them again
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
    log.debug(f"env_vars after req: '{env_vars}'")
    executor_config["env_vars"] = env_vars

    updated_context = init_context._replace(executor_config=executor_config)
    log.debug(
        f"creating '{executor_class_name}' with config: '{executor_config}'"
    )
    run_executor = executor_class.executor_creation_fn(updated_context)
    log.debug(f"run_executor: '{run_executor}'")
    return run_executor._step_handler


class RoutingStepHandler(StepHandler):
    def __init__(
        self,
        init_context: InitExecutorContext,
    ):
        self._init_context = init_context
        self._handler_cache: dict[str, StepHandler] = {}

    @property
    def name(self) -> str:
        return "RoutingStepHandler"

    def _get_step_tags(self, step_handler_context: StepHandlerContext):
        step_key = self._get_step_key(step_handler_context)
        step_tags = step_handler_context.step_tags or {}
        return step_tags.get(step_key)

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

    def _get_handler(
        self,
        step_handler_context: StepHandlerContext,
        should_report_config: bool = False,
    ) -> StepHandler:
        # 1. Op-level executor tag
        step_tags = self._get_step_tags(step_handler_context)
        log.debug(f"step_tags: '{step_tags}'")
        execution_config: ExecutionConfig | None = None
        step_tag_config = ExecutionConfig.from_run_tags(step_tags)
        if step_tag_config and step_tag_config.executor:
            execution_config = step_tag_config
            log.debug(f"from step tags: '{step_tag_config.executor}'")

        # 2. Run tags
        if not execution_config:
            run_tags = step_handler_context.dagster_run.tags or {}
            run_tag_config = ExecutionConfig.from_run_tags(run_tags)
            if run_tag_config and run_tag_config.executor:
                execution_config = execution_config or run_tag_config
                log.debug(f"from run tags: '{run_tag_config.executor}'")

        # 3. init_context/Launchpad executor config
        if not execution_config:
            executor_config = ExecutionConfig.from_executor_config(
                self._init_context.executor_config
            )
            if executor_config and executor_config.executor:
                execution_config = execution_config or executor_config
                log.debug(
                    f"from executor config: '{executor_config.executor}'"
                )

        handler_key = json.dumps(
            execution_config.executor.to_run_config(), sort_keys=True
        )
        if handler_key not in self._handler_cache:
            self._handler_cache[handler_key] = create_executor_step_handler(
                self._init_context,
                execution_config,
            )
        if should_report_config:
            step_handler_context.instance.report_engine_event(
                message="Resolved execution config",
                dagster_run=step_handler_context.dagster_run,
                step_key=self._get_step_key(step_handler_context),
                engine_event_data=EngineEventData(
                    metadata=execution_config.to_metadata()
                ),
            )

        return self._handler_cache[handler_key]

    def launch_step(self, step_handler_context):
        return self._get_handler(
            step_handler_context, should_report_config=True
        ).launch_step(step_handler_context)

    def check_step_health(self, step_handler_context):
        return self._get_handler(step_handler_context).check_step_health(
            step_handler_context
        )

    def terminate_step(self, step_handler_context):
        return self._get_handler(step_handler_context).terminate_step(
            step_handler_context
        )
