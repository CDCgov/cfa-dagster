# Execution and Deployment

Dagster execution has two separate parts:

- The **run launcher** determines where the overall Dagster run starts.
- The **executor** determines how the individual steps in that run execute.

Dagster first loads a **code location**, which contains the workflow definitions and their dependencies. The run launcher starts the run using that code location, and the executor runs the Ops and Assets selected for the run.

For example, a code location can be loaded by a local Dagster server, launched in Docker, or launched on an Azure Container App. The executor can then run its steps in one process, in multiple processes, in Docker containers, or as Azure tasks.

## Choosing an executor

| Executor                            | Where steps run                       | Build image | Update code location                    |
| ----------------------------------- | ------------------------------------- | ----------- | --------------------------------------- |
| `in_process_executor`               | In the same process as the run        | No          | No                                      |
| `multiprocess_executor`             | In separate local processes           | No          | No                                      |
| `docker_executor`                   | In Docker containers                  | Yes         | No, unless the image is hosted remotely |
| `azure_batch_executor`              | As Azure Batch tasks                  | Yes         | Only when deploying to production       |
| `azure_container_app_job_executor`  | As Azure Container App Job executions | Yes         | Only when deploying to production       |
| `azure_container_instance_executor` | As Azure Container Instances          | Yes         | Only when deploying to production       |

Use `in_process_executor` for the simplest local testing. Use `multiprocess_executor` when you need local parallel execution. Use `docker_executor` to test execution in containers on a developer machine. Use Azure Batch, Azure Container App Jobs, or Azure Container Instances when you need to test the corresponding cloud execution environment.

The example definitions include configurations for each supported executor in [`examples/dagster_defs.py`](https://github.com/CDCgov/cfa-dagster/blob/main/examples/dagster_defs.py).

## Developer and production workflows

### Local development

For local execution, update `dagster_defs.py` and run the local Dagster server. The in-process and multiprocess executors run directly on the developer machine and do not require a container image.

When using `docker_executor`, build the image before running steps in Docker. The example mounts the local definitions file into the container so that workflow changes can be tested without rebuilding for every edit.

### VAP-hosted development server

When using Azure Batch or Azure Container App Jobs from a VAP-hosted development server, the execution image must be built and pushed to a registry that the server can access. After changing the workflow or its dependencies, reload or update the development code location as required by that server.

### Production

Production code locations run from container images deployed to Azure Container Apps and are managed through the central Dagster server. After changing the workflow or its dependencies:

1. Build the image.
2. Push the image to ACR or GHCR.
3. Update the production code location to use the new image.

See [Going to Production](production.md) for the update script and Dagster UI workflow.

## Existing tutorials

- [Running a workflow through Docker](../tutorial/docker.md)
- [Running a workflow through Azure](../tutorial/azure.md)
- [Building and pushing an image](../tutorial/image.md)
- [Going to Production](production.md)
