#!/usr/bin/env -S uv run --script
# PEP 723 dependency definition: https://peps.python.org/pep-0723/
# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = [
#    "cfa-dagster[dev] @ git+https://github.com/cdcgov/cfa-dagster.git",
# ]
# ///

import json
import os
import subprocess

import dagster as dg
from dagster_azure.blob import (
    AzureBlobStorageDefaultCredential,
    AzureBlobStorageResource,
)

# ruff: noqa: F401
from cfa_dagster import (
    ADLS2PickleIOManager,
    Executor,
    GraphDimension,
    LogicAppEmailResource,
    azure_batch_executor,
    azure_container_app_job_executor,
    azure_container_instance_executor,
    collect_definitions,
    docker_executor,
    dynamic_executor,
    dynamic_graph_asset,
    get_webserver_url,
    is_production,
    start_dev_env,
)

# function to start the dev server
start_dev_env(__name__)

user = os.getenv("DAGSTER_USER")

IMAGE_REGISTRY = "cfaprdbatchcr"
image_tag = "latest" if is_production() else user
image = f"{IMAGE_REGISTRY}.azurecr.io/cfa-dagster:{image_tag}"

# Set DAGSTER_ALERT_EMAIL to enable the live email example below. Leaving it
# unset keeps the example safe to run without sending a notification.
email_test_recipient = os.getenv("DAGSTER_ALERT_EMAIL")


@dg.failure_hook(required_resource_keys={"logic_app_email"})
def email_test_failure_hook(context: dg.HookContext) -> None:
    """Send a safe failure summary for the live email-resource example."""
    step_key = getattr(context, "step_key", None) or getattr(
        context.op, "name", "unknown"
    )
    run_id = context.run_id
    run_url = f"{get_webserver_url()}/runs/{run_id}"
    context.resources.logic_app_email.send_notification(
        pipeline_name=context.job_name,
        activity=step_key,
        error_message=(
            f"Run ID: {run_id}\n"
            f"Failed step: {step_key}\n"
            f"Dagster run: {run_url}"
        ),
    )


# ----------------
# Execution Config - defines where your workflows run
# ----------------

# this should match your Dockerfile WORKDIR
workdir = "/app"

# executor config to enable profiling
profiling_config = {"profiling": {"enabled": True}}

# this is the default run config that launches the job in your local shell
# and executes each step in a separate system process
default_execution_config = Executor.multiprocess(profiling_config)

# configuring an executor to run each workflow step in a new Docker container
# add this to a job or the Definitions class to use it
docker_execution_config = Executor.docker(
    {
        # specify a default image
        "image": image,
        # set env vars here
        # "env_vars": ["SOME_VAR=some_val"],
        "container_kwargs": {
            "volumes": [
                # bind the ~/.azure folder for optional cli login
                f"/home/{user}/.azure:/root/.azure",
                # bind current file so we don't have to rebuild
                # the container image for workflow changes
                f"{__file__}:{workdir}/{os.path.basename(__file__)}",
            ]
        },
        **profiling_config,
    },
)


# configuring an executor to run each workflow step in a new Azure Container
# App Job execution
# add this to a job or the Definitions class to use it
azure_caj_execution_config = Executor.azure_container_app_job(
    {
        "container_app_job_name": "cfa-dagster",
        # specify a default image
        "image": image,
        # set env vars here
        # "env_vars": ["SOME_VAR=some_val"],
        **profiling_config,
    },
)

# configuring an executor to run each workflow steps in a new Azure Batch
# task for maximum scale
# add this to a job or the Definitions class to use it
azure_batch_execution_config = Executor.azure_batch(
    {
        # change the pool_name to your existing pool name
        "pool_name": "cfa-dagster",
        # specify a default image
        "image": image,
        # set env vars here
        # "env_vars": ["SOME_VAR=some_val"],
        "container_kwargs": {
            # set the working directory to match your Dockerfile
            # required for Azure Batch
            "working_dir": workdir,
            # mount config if your existing Batch pool already has Blob mounts
            # "volumes": [
            #     "nssp-etl:nssp-etl",
            # ]
        },
        **profiling_config,
    },
)

# configuring an executor to run an Azure Container Instance
# add this to a job or the Definitions class to use it
azure_container_instance_execution_config = Executor.azure_container_instance(
    {
        # specify a default image
        "image": image,
        # set env vars here
        # "env_vars": ["SOME_VAR=some_val"],
        "identity_name": "dagster-daemon-mi",
        **profiling_config,
    },
)


# ----------------
# Assets - operations that produce tracked artifacts
# ----------------


@dg.asset(
    description=(
        "Intentionally fails to exercise LogicAppEmailResource. "
        "Materialize it only when testing email delivery."
    ),
    hooks={email_test_failure_hook},
)
def logic_app_email_test_asset() -> None:
    raise RuntimeError("Intentional failure for LogicAppEmailResource testing")


@dg.asset(
    kinds={"azure_blob"},
    description="An asset that downloads a file from Azure Blob Storage",
)
def basic_blob_asset(azure_blob_storage: AzureBlobStorageResource):
    """
    An asset that downloads a config file from Azure Blob
    """
    print("Starting basic_blob_asset", flush=True)
    container_name = "cfadagsterdev"
    with azure_blob_storage.get_client() as blob_storage_client:
        container_client = blob_storage_client.get_container_client(
            container_name
        )
    downloader = container_client.download_blob("test-files/test_config.json")
    print("Downloaded file from blob!")
    return downloader.readall().decode("utf-8")


@dg.asset(
    description="An asset that runs R code",
)
def basic_r_asset(basic_blob_asset):
    subprocess.run("Rscript hello.R", shell=True, check=True)

    # Read the random number from output.txt
    with open("output.txt", "r") as f:
        random_number = f.read().strip()

    return dg.MaterializeResult(
        metadata={
            # add metadata from upstream asset
            "config": dg.MetadataValue.json(json.loads(basic_blob_asset)),
            # Dagster will plot numeric values as you repeat runs
            "output_value": dg.MetadataValue.int(int(random_number)),
        }
    )


class ParallelRAssetConfig(dg.ConfigurableResource):
    disease: GraphDimension[str] = GraphDimension(["COVID", "FLU", "RSV"])


@dynamic_graph_asset(
    description="A parallel asset that runs R code for different diseases",
)
def parallel_r_asset(
    context: dg.OpExecutionContext,
    parallel_r_asset_config: ParallelRAssetConfig,
):
    disease = parallel_r_asset_config.disease.current_value
    context.log.info(f"Running for disease: {disease}")
    subprocess.run(["Rscript", "hello.R", disease], check=True)


# ------------------------------------------------
# Jobs - tasks that don't produce tracked artifacts
# ------------------------------------------------

# only expose this job when running locally
if not is_production():

    @dg.op
    def build_image(context: dg.OpExecutionContext, should_push: bool):
        cmd = f"docker build -t {image} ."

        if should_push:
            subprocess.run(
                f"az login --identity && az acr login -n {IMAGE_REGISTRY}",
                check=True,
                shell=True,
            )
            cmd += " --push"

        context.log.debug(f"Running {cmd}")
        subprocess.run(cmd, check=True, shell=True)

    @dg.job(
        config=dg.RunConfig(
            ops={"build_image": {"inputs": {"should_push": False}}},
            # configure this job to run on your computer
            execution=default_execution_config.to_run_config(),
        ),
        executor_def=dynamic_executor(),
    )
    def build_image_job():
        build_image()


# --------------------------------------------
# Schedules - run your workflows automatically
# --------------------------------------------
schedule_every_wednesday = dg.ScheduleDefinition(
    name="weekly_cron",
    cron_schedule="0 9 * * 3",
    target=[basic_blob_asset, basic_r_asset],
)


# change storage accounts between dev and prod
storage_account = "cfadagster" if is_production() else "cfadagsterdev"

# automatically collect Dagster definitions from the current file
collected_defs = collect_definitions(globals())

# Create Dagster definitions
defs = dg.Definitions(
    **collected_defs,
    resources={
        # This IOManager lets Dagster serialize asset outputs and store them
        # in Azure to pass between assets
        "io_manager": ADLS2PickleIOManager(),
        # an example storage account
        "azure_blob_storage": AzureBlobStorageResource(
            account_url=f"{storage_account}.blob.core.windows.net",
            credential=AzureBlobStorageDefaultCredential(),
        ),
        "parallel_r_asset_config": ParallelRAssetConfig(),
        "logic_app_email": LogicAppEmailResource(
            default_recipients=(
                [email_test_recipient] if email_test_recipient else []
            ),
            data_factory_name="cfa-dagster-examples",
        ),
    },
    executor=dynamic_executor(
        # try switching to Azure compute after pushing your image
        default_config=default_execution_config,
        # default_config=docker_execution_config,
        # default_config=azure_caj_execution_config,
        # default_config=azure_batch_execution_config,
        # default_config=azure_container_instance_execution_config,
        # alternate configs show you default values in the Launchpad on hover
        alternate_configs=[
            default_execution_config,
            docker_execution_config,
            azure_caj_execution_config,
            azure_batch_execution_config,
            azure_container_instance_execution_config,
        ],
    ),
)
