lint:
	python -m pip install --upgrade pip uv
	python -m uv pip install --quiet --upgrade pycln isort ruff
	python -m ruff check --fix --exit-zero
	python -m pycln .
	python -m isort .
	python -m ruff format .

update:
	python -m pip install --upgrade pip uv
	python -m uv pip install --upgrade -r requirements.txt
