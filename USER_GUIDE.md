# User Guide for cfa-dagster

## Purpose

The purpose of this document is to explain Dagster jargon and provide guidance for Dagster workflow structure

See the [examples](examples/) first if you haven't done so already

## Basic Terminology

- [Materialize](https://docs.dagster.io/api/dagster/execution#dagster.materialize): to run an Asset or Job to get its output
- [Asset](https://docs.dagster.io/dagster-basics-tutorial/assets): a python function that generates persistent artifacts
- [Op](https://docs.dagster.io/guides/build/ops#inputs): a python function that doesn’t return anything, or only produces temporary results.
- [Job](https://docs.dagster.io/guides/build/jobs#uses): a python function that runs Assets or Ops with some configuration
- [Partition](https://docs.dagster.io/guides/build/partitions-and-backfills/partitioning-assets): a parameter to an Asset that allows parallel compute
- [Run Launcher](https://docs.dagster.io/deployment/execution/run-launchers#custom-run-launchers): the Python class that determines where the overall Dagster run starts, i.e. locally on your computer, in Docker, or in an Azure resource.
- [Executor](https://docs.dagster.io/guides/operate/run-executors#for-a-code-location): the Python class that determines how the steps (Ops and Assets) run within the run launcher environment, such as in one process, in multiple processes, or as separate Azure tasks.
- Code location: the workflow definitions and dependencies that Dagster loads. In production, a code location is deployed as a container image.
- [Backfill](https://docs.dagster.io/guides/build/partitions-and-backfills/backfilling-data): Materializing multiple partitions of an Asset at once aka running a python function parallelized against a set of parameters

### Execution model

Dagster loads a code location, the run launcher starts a run, and the executor determines how the run's steps execute. The run launcher and executor are separate settings: changing the executor changes step execution, while changing the run launcher changes the environment that hosts the run.

The following table summarizes the execution options supported by cfa-dagster:

| Executor                            | Where steps run                       | Build image | Update container registry               |
| ----------------------------------- | ------------------------------------- | ----------- | --------------------------------------- |
| `in_process_executor`               | Local processes (simplest)            | No          | No                                      |
| `multiprocess_executor`             | Separate local processes              | No          | No                                      |
| `docker_executor`                   | In Docker containers                  | Yes         | No, unless the image is hosted remotely |
| `azure_batch_executor`              | As Azure Batch tasks                  | Yes         | Only when deploying to production       |
| `azure_container_app_job_executor`  | As Azure Container App Job executions | Yes         | Only when deploying to production       |
| `azure_container_instance_executor` | As Azure Container Instances          | Yes         | Only when deploying to production       |

For the complete workflow for each environment, see the [execution and deployment guide](website/docs/getting-started/execution.md).

## Using Dagster in an Existing Repo

Using Dagster in an existing repo is as easy as adding a `dagster_defs.py` file to your repo root and including it and its dependencies in your `Dockerfile`. See the [examples](examples/) for reference files.

### Dockerfile requirements

Your `Dockerfile` must:

- Have `uv` installed
- Copy `dagster_defs.py` in the `WORKDIR`
- Sync Dagster's python dependencies and add them to the `PATH`

If your repo already has a `pyproject.toml` it is recommended to add your Dagster dependencies there instead of directly in the `dagster_defs.py`. That will allow your python package manager (`uv`) to perform dependency resolution and detect any conflicts.

### Sending email notifications

`LogicAppEmailResource` sends notifications through an Azure Logic App. The
Logic App URL is read from the `CFA-County-RT-Logic-App-Email-URL` secret in
the configured CFA Key Vault by default.

The resource is a generic notification sender; the calling Dagster code
decides when to send a message. It can be used from failure hooks, asset
checks, assets, ops, schedules, sensors, or other workflow code.

```python
import dagster as dg

from cfa_dagster import LogicAppEmailResource

email = LogicAppEmailResource(
    default_recipients=["developer@cdc.gov"],
    data_factory_name="my-data-factory",
)

defs = dg.Definitions(
    resources={"logic_app_email": email},
)
```

Call `send_notification` from an asset, op, or hook. Pass `recipients` to
override the resource defaults for a particular notification.
