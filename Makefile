.PHONY: setup demo real live report test prove lint scale

setup:            ## install everything into .venv
	uv sync

demo:             ## invented claims, no Kafka: about a minute
	uv run claimstream demo

real:             ## 50,000 claims from the public CMS files (downloads 46 MB once)
	uv run claimstream --lake lake/cms demo --source cms --claims 50000

live:             ## real Kafka, all streams running, and the delay of every alert
	scripts/kafka.sh start
	uv run claimstream --lake lake/live --kafka localhost:9092 live
	scripts/kafka.sh stop

report:           ## docs/index.html from the last live run
	uv run claimstream --lake lake/live report

test:
	uv run pytest -n 3 --dist loadfile

prove:            ## remove one safeguard at a time and check that a test notices
	uv run python tests/prove.py

lint:
	uv run ruff check . && uv run ruff format --check .

scale:            ## 10 million claims, takes several minutes and 8 GB of memory
	uv run python bench/scale.py --claims 10000000
