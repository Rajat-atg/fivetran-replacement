.PHONY: help batch-dags-deploy batch-dags-generate api-test full-pipeline-flow

ARGS ?=

help:
	@echo "Targets:"
	@echo "  make batch-dags-deploy ARGS=\"...\"  # open Cloud SQL tunnel, start local backend, generate+deploy DAGs"
	@echo "  make batch-dags-generate ARGS=\"...\" # same flow, but defaults to --generate-only"
	@echo "  make api-test ARGS=\"...\"           # open Cloud SQL + RDS tunnels, start local backend, run API tests"
	@echo "  make full-pipeline-flow ARGS=\"...\" # local backend+tunnels, streaming deploy, batch DAG deploy, API groups"

batch-dags-deploy:
	bash tests/api/run_batch_dag_test_local.sh $(ARGS)

batch-dags-generate:
	bash tests/api/run_batch_dag_test_local.sh --generate-only $(ARGS)

api-test:
	bash tests/api/run_with_tunnels.sh $(ARGS)

full-pipeline-flow:
	bash tests/api/run_full_pipeline_flow.sh $(ARGS)
