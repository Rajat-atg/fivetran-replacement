# Backend Testing

## What is covered

The backend test suite covers:

- API endpoints in `app/main.py` (health, validation, deployment happy path with mocks)
- Core model validation in `app/models.py`
- Utility helpers in `app/services/utils.py`
- Storage behavior in `app/services/storage_manager.py`
- Validator logic in `app/services/validators.py`
- Post-deploy check orchestration in `app/services/post_deploy_checks.py`
- Deployment test-gate runner in `app/services/test_runner.py`

## Run tests manually

From backend root:

```bash
cd ui/backend
python3 -m pytest -q
```

Or with the wrapper script:

```bash
cd ui/backend
./scripts/run_backend_tests.sh
```

Run only deployment gate tests:

```bash
python3 -m pytest -m post_terraform -q
python3 -m pytest -m post_db_seed -q
```

## Run tests automatically from code (deployment flow)

`create_deployment` in `app/main.py` runs test gates at two checkpoints:

- after Terraform apply: `post_terraform`
- after DB seed: `post_db_seed`

If a gate fails, deployment fails immediately.

### Control flags

- `DEPLOYMENT_TEST_GATES_ENABLED` (default: `true`)
- `DEPLOYMENT_TEST_COMMAND_POST_TERRAFORM` (optional override)
- `DEPLOYMENT_TEST_COMMAND_POST_DB_SEED` (optional override)

If override commands are not set, defaults are:

- `python3 -m pytest -m post_terraform -q`
- `python3 -m pytest -m post_db_seed -q`

## Recommended usage

- Local development: run full suite manually before deploy.
- CI/CD: run full suite (`pytest -q`) and block merge/deploy on failure.
- Runtime deployment: keep gate checks enabled to fail fast on regressions.
