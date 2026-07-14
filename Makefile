# DataFlowX convenience commands
# Usage: make <target>

.PHONY: help up down logs ps build scale-workers restart clean seed-csv seed-json

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

up:  ## Build images and start the whole stack
	docker compose up -d --build

down:  ## Stop and remove containers
	docker compose down

clean:  ## Stop and remove containers + volumes (wipes all data)
	docker compose down -v

ps:  ## Show running services
	docker compose ps

logs:  ## Tail logs for all services
	docker compose logs -f

logs-worker:  ## Tail worker logs only
	docker compose logs -f worker

build:  ## Rebuild api + worker images
	docker compose build api worker

restart:  ## Restart api + worker
	docker compose restart api worker

scale-workers:  ## Scale workers, e.g. make scale-workers N=5
	docker compose up -d --scale worker=$(or $(N),3)

seed-csv:  ## Upload the sample CSV to the running API
	curl -s -F "file=@samples/sample.csv" http://localhost:8000/upload/csv | python3 -m json.tool

seed-json:  ## Upload the sample JSON to the running API
	curl -s -F "file=@samples/sample.json" http://localhost:8000/upload/json | python3 -m json.tool
