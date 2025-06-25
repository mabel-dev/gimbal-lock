#!/usr/bin/env python3
"""
Basic query runner for Gimbal Lock

Executes all YAML-defined queries using Opteryx.
Does not collect telemetry — just checks execution success.
"""

import os
import glob
import yaml
from typing import List, Dict

from opteryx import query_to_arrow  # adjust if using a session wrapper

QUERY_DIR = "./queries"


def load_queries_from_yaml(directory: str) -> List[Dict]:
    """Load all query definitions from YAML files in the given directory."""
    query_files = glob.glob(os.path.join(directory, "**/*.yaml"), recursive=True)
    queries = []
    for file_path in query_files:
        with open(file_path, "r") as f:
            contents = yaml.safe_load(f)
            if isinstance(contents, list):
                queries.extend(contents)
            elif isinstance(contents, dict):
                queries.append(contents)
    return queries


def run_single_query(qdef: Dict):
    name = qdef.get("name", "<unnamed>")
    print(f"▶ {name}")
    try:
        result = query_to_arrow(qdef["sql"])
        _ = list(result)  # Force execution
        print(f"✔ {name}")
    except Exception as e:
        print(f"❌ {name} FAILED")
        print(f"    {type(e).__name__}: {e}")


def run_all_queries():
    queries = load_queries_from_yaml(QUERY_DIR)
    print(f"🔍 Loaded {len(queries)} queries.\n")

    for qdef in queries:
        run_single_query(qdef)


if __name__ == "__main__":
    run_all_queries()