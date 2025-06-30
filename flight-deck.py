#!/usr/bin/env python3
"""
Basic query runner for Gimbal Lock

Executes all YAML-defined queries using Opteryx.
Does not collect telemetry — just checks execution success.
"""

import glob
import os
import time
from typing import Dict
from typing import List

import opteryx
import yaml
from opteryx import Connection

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


def run_single_query(qdef: Dict) -> int:
    conn = Connection()
    name = qdef.get("name", "<unnamed>")
    print(f"▶ {name}", end=" ", flush=True)
    try:
        curr = conn.cursor()
        start_time = time.perf_counter_ns()
        t = curr.execute_to_arrow(qdef["sql"])
        end_time = time.perf_counter_ns()
        print(f"✔ ({t.shape}) executed in {(end_time - start_time) / 1_000_000:.2f} ms")
        return end_time - start_time
    except Exception as e:
        print("❌ FAILED")
        print(f"    {type(e).__name__}: {e}")


def run_all_queries():
    queries = load_queries_from_yaml(QUERY_DIR)
    print(f"Found opteryx version {opteryx.__version__}")
    print(f"🔍 Loaded {len(queries)} queries.\n")

    elasped_time = 0

    for qdef in queries:
        elasped_time += run_single_query(qdef)

    print(f"\nTotal execution time: {elasped_time / 1_000_000:.2f} ms")

if __name__ == "__main__":
    run_all_queries()
