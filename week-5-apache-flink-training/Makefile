include flink-env.env

PLATFORM ?= linux/amd64

# COLORS
GREEN  := $(shell tput -Txterm setaf 2)
YELLOW := $(shell tput -Txterm setaf 3)
WHITE  := $(shell tput -Txterm setaf 7)
RESET  := $(shell tput -Txterm sgr0)


TARGET_MAX_CHAR_NUM=20

## Show help with `make help`
help:
	@echo ''
	@echo 'Usage:'
	@echo '  ${YELLOW}make${RESET} ${GREEN}<target>${RESET}'
	@echo ''
	@echo 'Targets:'
	@awk '/^[a-zA-Z\-\_0-9]+:/ { \
		helpMessage = match(lastLine, /^## (.*)/); \
		if (helpMessage) { \
			helpCommand = substr($$1, 0, index($$1, ":")-1); \
			helpMessage = substr(lastLine, RSTART + 3, RLENGTH); \
			printf "  ${YELLOW}%-$(TARGET_MAX_CHAR_NUM)s${RESET} ${GREEN}%s${RESET}\n", helpCommand, helpMessage; \
		} \
	} \
	{ lastLine = $$0 }' $(MAKEFILE_LIST)

.PHONY: build
## Builds the Flink base image with pyFlink and connectors installed
build:
	docker build --platform ${PLATFORM} -t ${IMAGE_NAME} .

.PHONY: up
## Builds the base Docker image and starts Flink cluster
up:
	docker compose --env-file flink-env.env up --build --remove-orphans  -d

.PHONY: down
## Shuts down the Flink cluster
down:
	docker compose down --remove-orphans

.PHONY: job
## Submit the Flink job
job:
	docker compose exec jobmanager ./bin/flink run -py /opt/src/job/start_job.py --pyFiles /opt/src -d

aggregation_job:
	docker compose exec jobmanager ./bin/flink run -py /opt/src/job/aggregation_job.py --pyFiles /opt/src -d

# ---------------------------------------------------------------- sessionization assignment
LOCAL = docker compose -f docker-compose.yml -f docker-compose.local.yml --env-file flink-env.env

.PHONY: assignment
## Submit the sessionization job (src/job/assignment.py)
assignment:
	docker compose exec jobmanager ./bin/flink run -py /opt/src/job/assignment.py --pyFiles /opt/src -d

.PHONY: test
## Run the sessionization tests inside the Flink container (after make local-up)
test:
	$(LOCAL) exec jobmanager bash -c "pip install -q pytest && cd /opt/src && python -m pytest -q tests"

.PHONY: local-up
## Start Flink with a local Kafka and Postgres (no bootcamp credentials needed)
local-up:
	$(LOCAL) up --build --remove-orphans -d

.PHONY: produce
## Send simulated web traffic to the local Kafka topic
produce:
	$(LOCAL) run --rm producer

.PHONY: local-assignment
## Submit the sessionization job against the local Kafka and Postgres
local-assignment:
	$(LOCAL) exec jobmanager ./bin/flink run -py /opt/src/job/assignment.py --pyFiles /opt/src -d

.PHONY: results
## Show the per-host averages written by the job
results:
	$(LOCAL) exec postgres psql -U postgres -c "SELECT host, num_sessions, ROUND(avg_events_per_session::numeric, 2) AS avg_events_per_session FROM avg_events_per_session_by_host ORDER BY avg_events_per_session DESC;"

.PHONY: local-down
## Stop the local setup
local-down:
	$(LOCAL) --profile producer down --remove-orphans

.PHONY: stop
## Stops all services in Docker compose
stop:
	docker compose stop

.PHONY: start
## Starts all services in Docker compose
start:
	docker compose start

.PHONY: clean
## Stops and removes the Docker container as well as images with tag `<none>`
clean:
	docker compose stop
	docker ps -a --format '{{.Names}}' | grep "^${CONTAINER_PREFIX}" | xargs -I {} docker rm {}
	docker images | grep "<none>" | awk '{print $3}' | xargs -r docker rmi
	# Uncomment line `docker rmi` if you want to remove the Docker image from this set up too
	# docker rmi ${IMAGE_NAME}
