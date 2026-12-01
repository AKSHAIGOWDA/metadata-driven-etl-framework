"""CLI runner for the Metadata-Driven ETL Framework."""

import argparse
import json
import logging

from src.etl_framework.config_loader import load_configs
from src.etl_framework.engine import MetadataETLEngine

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run metadata-driven ETL pipelines.")
    parser.add_argument("--config", default="configs/pipelines.json")
    parser.add_argument("--db", default="metadata_etl.db")
    args = parser.parse_args()

    configs = load_configs(args.config)
    engine = MetadataETLEngine(args.db)
    try:
        summary = engine.run_all(configs)
        print(json.dumps(summary, indent=2))
    finally:
        engine.close()


if __name__ == "__main__":
    main()
