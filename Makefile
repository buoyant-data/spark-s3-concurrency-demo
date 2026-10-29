# Spark 4.2 + Delta Lake on S3: multi-process write concurrency demo.
#
# Prereqs: docker + docker compose, JDK 17 or 21, python3, and a Spark 4.2
# distribution unpacked under tools/ (see README.md -> Setup).

WRITERS ?= 6
APPENDS ?= 20
ROWS    ?= 10

.PHONY: up down probe warm test test-props-off test-conditional-off test-all clean

up: ## Start LocalStack and create the bucket
	docker compose up -d --wait localstack
	docker compose up bucket-init

down: ## Stop and remove LocalStack
	docker compose down -v

probe: ## Verify LocalStack enforces S3 conditional writes (required for results to mean anything)
	scripts/probe_conditionals.sh

warm: ## Resolve all maven dependencies once (avoids ivy cache races between concurrent writers)
	scripts/run_test.sh warmup 1 1 1

# Experiment under test on this branch: do the two S3A create() properties
# (fs.s3a.create.conditional.enabled=true + fs.s3a.create.performance=true,
# both applied by scripts/spark_common.py when DEMO_S3A_CREATE_PROPS is on)
# change the multi-driver commit-safety outcome vs the recorded baseline?
test: ## Experiment: both S3A create properties ON (this branch's default config)
	scripts/run_test.sh create-perf-w$(WRITERS)-a$(APPENDS) $(WRITERS) $(APPENDS) $(ROWS)

test-props-off: ## Control: both properties OFF — reproduces the baseline configuration exactly
	DEMO_S3A_CREATE_PROPS=0 \
	scripts/run_test.sh props-off-w$(WRITERS)-a$(APPENDS) $(WRITERS) $(APPENDS) $(ROWS)

test-conditional-off: ## Control: baseline config + S3A conditional create DISABLED (pre-HADOOP-19256 behaviour)
	DEMO_S3A_CREATE_PROPS=0 \
	scripts/run_test.sh conditional-off-w$(WRITERS)-a$(APPENDS) $(WRITERS) $(APPENDS) $(ROWS) \
		spark.hadoop.fs.s3a.create.conditional.enabled=false

test-all: probe warm test test-props-off ## Full experiment: probe, warm-up, props-on run, props-off control

clean: ## Remove run results (keeps tools/)
	rm -rf results/
