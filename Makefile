.PHONY: install test test-unit build-web run-demo eval-live docker-build

install:
	pip install -e ".[dev]"

test:
	pytest -q

test-unit:
	pytest -q tests/unit

build-web:
	cd web && npm install && npm run build

run-demo:
	python -m datamate.interfaces.api.server --demo --port 8080

eval-live:
	python -m evals.agent_eval.runner --base-url http://127.0.0.1:8080 --dataset evals/agent_eval/dataset_v1.json --output-dir runs/agent_eval_v1

docker-build:
	docker build -t datamate:local .
