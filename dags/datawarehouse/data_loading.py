import json
from datetime import date
import logging
from pathlib import Path


logger = logging.getLogger(__name__)


def load_json_data():
    folder_path = Path("./data/yt_data_files")
    json_files = folder_path.glob("*.json")
    latest_file = max(json_files, key=lambda f: f.stat().st_ctime)

    try:
        logger.info(f"Processing File: {latest_file}")

        with open(latest_file, "r", encoding="utf-8") as raw_data:
            data = json.load(raw_data)

        return data
    except FileNotFoundError:
        logger.error(f"File not found: {latest_file}")
        raise
    except json.JSONDecodeError:
        logger.error(f"Invalid JSON file: {latest_file}")
        raise


