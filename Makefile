# Spark 4.2 + Delta Lake on S3: multi-process write concurrency demo.
#
# Prereqs: docker + docker compose, JDK 17 or 21, python3, and a Spark 4.2
# distribution unpacked under tools/ (see README.md -> Setup).

WRITERS ?= 6
APPENDS ?= 20
ROWS    ?= 10

.PHONY: up down probe warm test test-safe-off test-all clean

up: ## Start LocalStack and create the bucket
	docker compose up -d --wait localstack
	docker compose up bucket-init

down: ## Stop and remove LocalStack
	docker compose down -v

probe: ## Verify LocalStack enforces S3 conditional writes (required for results to mean anything)
	scripts/probe_conditionals.sh

warm: ## Resolve all maven dependencies once (avoids ivy cache races between concurrent writers)
	scripts/run_test.sh warmup 1 1 1

test: ## Default configuration: hadoop-aws 3.5.0 conditional create enabled (its default)
	scripts/run_test.sh default-w$(WRITERS)-a$(APPENDS) $(WRITERS) $(APPENDS) $(ROWS)

test-conditional-off: ## Control: same test with S3A conditional create DISABLED (pre-HADOOP-19256 behaviour)
	scripts/run_test.sh conditional-off-w$(WRITERS)-a$(APPENDS) $(WRITERS) $(APPENDS) $(ROWS) \
		spark.hadoop.fs.s3a.create.conditional.enabled=false

test-all: probe warm test test-conditional-off ## Full experiment: probe, warm-up, default run, control run

clean: ## Remove run results (keeps tools/)
	rm -rf results/
