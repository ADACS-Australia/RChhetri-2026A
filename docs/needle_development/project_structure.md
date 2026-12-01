# Project Structure

## Needle

The program logic is stored in `needle/` and split into directories that define the code's scope and responsibility.

- `config/` - Data structures that act as static configuration for needle modules. May also contain some logic attached to the config classes.
- `modules/` - Python-scoped business logic. User-facing code should be runnable natively and include a CLI entrypoint. Doesn't know anything about the orchestrator.
- `tasks/` - Prefect-scoped business logic. Contains Prefect `tasks` that are run by flows. These tasks typically construct data models using `config`s and runtime variables, then pass them to `modules` to do work on.
- `flows/` - Prefect-scoped orchestration logic. Flows should focus only on orchestration and as little on logic and work as possible. Flows should call `tasks` and not `modules`.
- `lib/` - Miscellaneous tools for use by all components.
- `cli.py` - Used to access the main pipeline, module, validation, and display commands.
- `deployment.py` - Implements the entrypoints and logic behind Needle's deployment processes.

## Docs

Contains the project documentation. The `docs/` directory lives at the repository root, alongside `needle/`.

## Container

Stores Dockerfiles:

- `base.Dockerfile` - The base dockerfile that installs fundamental libraries. Mainly `WSClean` and `CASA`.
- `needle.Dockerfile` - The runtime dockerfile. Installs the needle module on top of the base. Sets up env variables and CASA config.

The base dockerfile takes a long time to build, which is the main reason it's separated.

## Tests

Contains the unit tests. Needle uses the [pytest](https://docs.pytest.org/en/stable/) suite.

To run the tests, the test libraries must be installed

```bash
pip install ".[tests]"
```

Tests can be run with pytest

```bash
pytest -v .
```
