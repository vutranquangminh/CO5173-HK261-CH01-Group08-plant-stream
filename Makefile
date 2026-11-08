# One-command entry points. Only Docker is required.
#   make demo                                   end-to-end check of the pipeline
#   make sim SCENARIO=production                plant simulator, simulator/scenarios/production.yaml
#   make job JOB=br3_machine_health RUN_MODE=stream KEYSPACE=plant

COMPOSE  := docker compose -f docker-compose.dev.yml
JOB      ?= template_job
RUN_MODE ?= batch
KEYSPACE ?= plant
TABLE    ?= sensor_minute
DURATION ?= 90
SAMPLE_ARGS ?=
SCENARIO ?= normal
SIM_ARGS ?=

.PHONY: help up down clean build test sample sim seed samples job demo demo-maintenance check cqlsh

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-17s %s\n", $$1, $$2}'

up: ## Start Kafka and Cassandra, create topics and tables
	$(COMPOSE) up -d --wait kafka cassandra
	$(COMPOSE) run --rm kafka-init
	$(COMPOSE) run --rm cassandra-init

build: ## Build the Java modules (Maven in Docker)
	$(COMPOSE) run --rm maven -q package -DskipTests

test: ## Build and run the unit tests
	$(COMPOSE) run --rm maven verify

sample: build ## Publish DURATION seconds of fake sensor-readings (SAMPLE_ARGS="--degrade L1-CAPPER")
	$(COMPOSE) run --rm producer --seconds $(DURATION) $(SAMPLE_ARGS)

sim: build ## Run scenario SCENARIO of simulator/scenarios/ in real time (SIM_ARGS="--seconds 120 --lines 12")
	$(COMPOSE) run --rm simulator --scenario simulator/scenarios/$(SCENARIO).yaml $(SIM_ARGS)

seed: ## Kaggle Azure PdM CSVs in data/seed/azure-pdm -> data/seed (seed.parquet, profile, maintenance.csv, summary)
	$(MAKE) job JOB=seed_prepare RUN_MODE=batch

samples: build ## Regenerate contracts/samples (one simulated day, at most 1000 records per topic)
	$(COMPOSE) run --rm --no-deps --entrypoint java simulator -cp /opt/app/simulator/target/plant-stream-simulator.jar \
	  vn.edu.hcmut.plantstream.simulator.ContractSamples contracts/samples

job: build ## Run job $(JOB) of the spark-jobs jar (RUN_MODE=batch drains and exits, stream runs until Ctrl+C)
	RUN_MODE=$(RUN_MODE) KEYSPACE=$(KEYSPACE) $(COMPOSE) run --rm spark $(JOB)

check: ## Row count and first rows of KEYSPACE.TABLE
	$(COMPOSE) exec -T cassandra cqlsh -e "SELECT COUNT(*) FROM $(KEYSPACE).$(TABLE); SELECT * FROM $(KEYSPACE).$(TABLE) LIMIT 5;"

cqlsh: ## Interactive cqlsh
	$(COMPOSE) exec cassandra cqlsh

demo: up ## Stack + sample data + template job + check
	$(MAKE) sample
	$(MAKE) job JOB=template_job RUN_MODE=batch
	$(MAKE) check TABLE=sensor_minute

demo-maintenance: up ## BR3 + BR4 scenario for recording: L3-MIXER degrades, health falls, repair plan ranks it first
	$(MAKE) sample DURATION=120
	$(MAKE) job JOB=raw_to_parquet
	$(MAKE) job JOB=br3_baseline
	RUN_MODE=stream $(COMPOSE) run -d --name br3-demo spark br3_machine_health
	$(MAKE) sample DURATION=180 SAMPLE_ARGS="--degrade L3-MIXER"
	-docker rm -f br3-demo
	$(MAKE) job JOB=br4_repair_plan SLOPE_FULL=50
	$(MAKE) check TABLE=repair_plan

down: ## Stop containers, keep data
	$(COMPOSE) --profile jobs down

clean: ## Stop containers, delete volumes, checkpoints, generated data and build output (keeps data/seed/azure-pdm)
	$(COMPOSE) run --rm --no-deps --entrypoint rm spark -rf checkpoints data/raw data/simulator data/eval \
	  data/seed/seed.parquet data/seed/profile data/seed/maintenance.csv data/seed/summary.json \
	  spark/target tools/target simulator/target
	$(COMPOSE) --profile jobs down -v
