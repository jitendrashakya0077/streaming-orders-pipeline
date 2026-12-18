.PHONY: test demo clean

test:
	python -m pytest

demo:
	PYTHONPATH=src python -m stream_pipeline.cli generate --out-dir data/arrivals
	PYTHONPATH=src python -m stream_pipeline.cli run --replay --arrivals data/arrivals --input data/staging --output data/warehouse
	PYTHONPATH=src python -m stream_pipeline.cli verify --output data/warehouse

clean:
	rm -rf data .pytest_cache spark-warehouse metastore_db derby.log
