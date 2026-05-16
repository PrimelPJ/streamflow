STREAM       ?= streamflow-events
REGION       ?= us-east-1
COUNT        ?= 500
RATE         ?= 50
JOB          ?= streamflow-etl
TF_DIR       := infra/

.PHONY: install test lint deploy destroy produce run-glue clean

install:
	pip install -r requirements.txt -r requirements-dev.txt

test:
	pytest tests/ -v --tb=short

lint:
	ruff check producer/ consumer/ tests/

# Infrastructure
deploy:
	cd $(TF_DIR) && terraform init && terraform apply -auto-approve \
		-var="stream_name=$(STREAM)" -var="region=$(REGION)"

destroy:
	cd $(TF_DIR) && terraform destroy -auto-approve

# Produce synthetic events
produce:
	python -m producer.producer --stream $(STREAM) --region $(REGION) \
		synthetic --count $(COUNT) --rate $(RATE)

# Run Glue ETL job manually
run-glue:
	aws glue start-job-run --job-name $(JOB) --region $(REGION)

clean:
	rm -rf .terraform infra/.build __pycache__ .pytest_cache
