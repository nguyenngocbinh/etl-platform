.PHONY: format lint test run

format:
	python -m compileall src scripts

lint:
	python -m compileall src scripts

test:
	python -m compileall src scripts

run:
	python -m src.main
