#!/usr/bin/env python3
"""
Synthetic Space-Themed Dataset Generator for Benchmarking

Generates partitioned Parquet datasets for use with Opteryx or other engines.
Designed for reproducible generation using a seed, and simple relational joins.

Usage:
    python generate_data.py --scale 1 --output-dir ./data --partition-size 100000 --seed 42
"""

import os
import random
import argparse
from datetime import datetime, timedelta
from typing import Optional

import orso.faker
import pyarrow as pyarrow
import pyarrow.parquet as pq
import pyarrow.compute as pc

try:
    import orso
    name_generator = orso.faker.generate_random_name
except ImportError:
    # Fallback to a simple name generator if orso is not available
    def name_generator():
        return f"Name-{random.randint(1, 1000000)}"

ROW_MULTIPLIERS = {
    "missions": 1_000_000,
    "telemetry": 10_000_000,
    "astronauts": 500,
    "spacecraft": 100,
    "launch_sites": 50,
    "bodies": 30,
    "sensors": 20,
}


def ensure_dir(path: str):
    os.makedirs(path, exist_ok=True)


def generate_ids(n: int, prefix: str) -> list[str]:
    return [f"{prefix}{i:05}" for i in range(n)]


def write_partitions(table: pyarrow.Table, out_dir: str, partition_size: int):
    ensure_dir(out_dir)
    total_rows = table.num_rows
    for i in range(0, total_rows, partition_size):
        chunk = table.slice(i, partition_size)
        fname = os.path.join(out_dir, f"part-{i // partition_size:03}.parquet")
        pq.write_table(chunk, fname)


def generate_astronauts(n: int, seed: int) -> pyarrow.Table:
    random.seed(seed)
    ids = generate_ids(n, "AST")
    names = [name_generator() for i in range(n)]
    countries = [random.choice(["USA", "Russia", "China", "India", "EU", "Brazil", "Australia", "Japan", "Italy", "Germany"]) for _ in range(n)]
    birthdays = [datetime(1960, 1, 1) + timedelta(days=random.randint(0, 20000)) for _ in range(n)]

    return pyarrow.table({
        "astronaut_id": ids,
        "name": names,
        "country": countries,
        "birthdate": pyarrow.array(birthdays, type=pyarrow.timestamp("ms")),
    })


def generate_spacecraft(n: int) -> pyarrow.Table:
    ids = generate_ids(n, "SC")
    names = [f"SC-{i}" for i in range(n)]
    types = ["orbiter", "lander", "probe", "shuttle", "rover", "satellite", "telescope", "station", "module", "supply"]
    return pyarrow.table({
        "spacecraft_id": ids,
        "name": names,
        "type": [random.choice(types) for _ in range(n)],
        "capacity": [random.randint(2, 12) for _ in range(n)],
        "in_service": [random.choice([True, False]) for _ in range(n)],
    })


def generate_launch_sites(n: int) -> pyarrow.Table:
    ids = generate_ids(n, "LS")
    countries = ["USA", "Kazakhstan", "India", "China", "ESA", "Japan"]
    return pyarrow.table({
        "launch_site_id": ids,
        "site_name": [f"Site {i}" for i in range(n)],
        "country": [random.choice(countries) for _ in range(n)],
        "latitude": [random.uniform(-90, 90) for _ in range(n)],
        "longitude": [random.uniform(-180, 180) for _ in range(n)],
    })


def generate_bodies(n: int) -> pyarrow.Table:
    ids = generate_ids(n, "BOD")
    names = ["Mars", "Venus", "Europa", "Titan", "Io", "Enceladus", "Ganymede", "Moon", "Ceres", "Pluto", "Mercury", "Jupiter", "Saturn", "Uranus", "Neptune", "Asteroid Belt", "Kuiper Belt", "Oort Cloud"]
    types = ["planet", "moon", "asteroid", "comet", "dwarf planet", "star", "galaxy", "nebula", "black hole", "quasar"]
    return pyarrow.table({
        "destination_id": ids,
        "name": [random.choice(names) + f" {i}" for i in range(n)],
        "type": [random.choice(types) for _ in range(n)],
        "distance_au": [round(random.uniform(0.1, 30.0), 3) for _ in range(n)],
    })


def generate_sensors(n: int) -> pyarrow.Table:
    ids = generate_ids(n, "SNS")
    return pyarrow.table({
        "sensor_id": ids,
        "name": [f"Sensor-{i}" for i in range(n)],
        "unit": [random.choice(["C", "kPa", "rad", "g", "m/s²"]) for _ in range(n)],
        "range_min": [-100.0 for _ in range(n)],
        "range_max": [100.0 for _ in range(n)],
    })


def generate_missions(n: int, fk_refs: dict, seed: int) -> pyarrow.Table:
    random.seed(seed)
    dates = [datetime(2000, 1, 1) + timedelta(days=random.randint(0, 8000)) for _ in range(n)]
    return pyarrow.table({
        "mission_id": generate_ids(n, "MIS"),
        "astronaut_id": [random.choice(fk_refs["astronauts"]) for _ in range(n)],
        "spacecraft_id": [random.choice(fk_refs["spacecraft"]) for _ in range(n)],
        "launch_site_id": [random.choice(fk_refs["launch_sites"]) for _ in range(n)],
        "destination_id": [random.choice(fk_refs["bodies"]) for _ in range(n)],
        "duration_days": [random.randint(5, 500) for _ in range(n)],
        "launch_date": pyarrow.array(dates, type=pyarrow.timestamp("ms")),
        "success": [random.choice([True, False]) for _ in range(n)],
        "mass_kg": [round(random.uniform(500, 25000), 1) for _ in range(n)],
    })


def generate_telemetry(n: int, mission_ids: list[str], sensor_ids: list[str], seed: int) -> pyarrow.Table:
    random.seed(seed)
    base_time = datetime(2020, 1, 1)
    timestamps = [base_time + timedelta(seconds=random.randint(0, 3600 * 24 * 10)) for _ in range(n)]
    return pyarrow.table({
        "mission_id": [random.choice(mission_ids) for _ in range(n)],
        "timestamp": pyarrow.array(timestamps, type=pyarrow.timestamp("ms")),
        "sensor_id": [random.choice(sensor_ids) for _ in range(n)],
        "value": [round(random.uniform(-100, 100), 3) for _ in range(n)],
    })


def main(scale: int, output_dir: str, partition_size: int, seed: Optional[int]):
    used_seed = seed if seed is not None else random.randint(0, 1_000_000_000)
    print(f"🔢 Using seed: {used_seed}")

    random.seed(used_seed)

    # Generate fixed tables
    astronauts = generate_astronauts(ROW_MULTIPLIERS["astronauts"], used_seed)
    spacecraft = generate_spacecraft(ROW_MULTIPLIERS["spacecraft"])
    launch_sites = generate_launch_sites(ROW_MULTIPLIERS["launch_sites"])
    bodies = generate_bodies(ROW_MULTIPLIERS["bodies"])
    sensors = generate_sensors(ROW_MULTIPLIERS["sensors"])

    fk_refs = {
        "astronauts": astronauts["astronaut_id"].to_pylist(),
        "spacecraft": spacecraft["spacecraft_id"].to_pylist(),
        "launch_sites": launch_sites["launch_site_id"].to_pylist(),
        "bodies": bodies["destination_id"].to_pylist(),
        "sensors": sensors["sensor_id"].to_pylist(),
    }

    n_missions = scale * ROW_MULTIPLIERS["missions"]
    n_telemetry = scale * ROW_MULTIPLIERS["telemetry"]

    missions = generate_missions(n_missions, fk_refs, used_seed)
    telemetry = generate_telemetry(n_telemetry, missions["mission_id"].to_pylist(), fk_refs["sensors"], used_seed)

    print("💾 Writing data...")
    write_partitions(astronauts, os.path.join(output_dir, "astronauts"), partition_size)
    write_partitions(spacecraft, os.path.join(output_dir, "spacecraft"), partition_size)
    write_partitions(launch_sites, os.path.join(output_dir, "launch_sites"), partition_size)
    write_partitions(bodies, os.path.join(output_dir, "bodies"), partition_size)
    write_partitions(sensors, os.path.join(output_dir, "sensors"), partition_size)
    write_partitions(missions, os.path.join(output_dir, "missions"), partition_size)
    write_partitions(telemetry, os.path.join(output_dir, "telemetry"), partition_size)

    print("✅ Done!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", type=int, default=1, help="Scale factor for data size (default 1 = 1M missions)")
    parser.add_argument("--output-dir", type=str, default="./data/", help="Directory to write data to")
    parser.add_argument("--partition-size", type=int, default=100_000, help="Number of rows per Parquet file")
    parser.add_argument("--seed", type=int, default=None, help="Optional random seed (printed if not provided)")

    args = parser.parse_args()
    main(scale=args.scale, output_dir=args.output_dir, partition_size=args.partition_size, seed=args.seed)
