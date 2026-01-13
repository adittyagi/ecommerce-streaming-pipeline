# Variables
PYTHON := python3
PIP := pip3
TERRAFORM := terraform
AWS_REGION := us-east-1

help: ## Show this help message
	@echo 'Usage: make [target]'
	@echo ''
	@echo 'Targets:'
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-20s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# ===========================
# Python
# ===========================

install: ## Install production dependencies
	$(PIP) install -r requirements.txt

install-dev: ## Install development dependencies
	$(PIP) install -r requirements.txt
	$(PIP) install -r requirements-dev.txt
	pre-commit install

lint: ## Run linters
	flake8 producer spark_jobs lambda tests
	black --check producer spark_jobs lambda tests
	mypy producer spark_jobs lambda --ignore-missing-imports

format: ## Format code
	black producer spark_jobs lambda tests
	isort producer spark_jobs lambda tests

test: ## Run tests
	pytest tests/ -v --cov=producer --cov=spark_jobs --cov-report=term-missing

test-ci: ## Run tests for CI
	pytest tests/ -v --cov=producer --cov=spark_jobs --cov-report=xml

# ===========================
# Terraform
# ===========================

tf-init: ## Initialize Terraform
	cd terraform && $(TERRAFORM) init

tf-plan: ## Plan Terraform changes
	cd terraform && $(TERRAFORM) plan

tf-apply: ## Apply Terraform changes
	cd terraform && $(TERRAFORM) apply

tf-destroy: ## Destroy Terraform resources
	cd terraform && $(TERRAFORM) destroy

tf-fmt: ## Format Terraform files
	cd terraform && $(TERRAFORM) fmt -recursive

tf-validate: ## Validate Terraform files
	cd terraform && $(TERRAFORM) validate

# ===========================
# Deployment
# ===========================

deploy: tf-init tf-apply upload-scripts ## Full deployment
	@echo "Deployment complete!"

upload-scripts: ## Upload scripts to S3
	@echo "Uploading Spark jobs to S3..."
	./scripts/upload_scripts.sh

destroy: tf-destroy ## Destroy all resources
	@echo "All resources destroyed!"

# ===========================
# Producers
# ===========================

run-clickstream: ## Run clickstream producer
	cd producer && $(PYTHON) clickstream_producer.py --rate 100

run-transactions: ## Run transaction producer
	cd producer && $(PYTHON) transaction_producer.py --rate 50

# ===========================
# Utilities
# ===========================

clean: ## Clean up generated files
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".mypy_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
	find . -type f -name ".coverage" -delete 2>/dev/null || true
	rm -rf htmlcov/ dist/ build/ 2>/dev/null || true
	@echo "Cleaned!"

check-aws: ## Check AWS credentials
	aws sts get-caller-identity

show-outputs: ## Show Terraform outputs
	cd terraform && $(TERRAFORM) output

