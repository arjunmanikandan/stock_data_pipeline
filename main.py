import logging
import os
from pathlib import Path
from dotenv import load_dotenv
from snowflake_manager import SnowflakeManager

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

# Auto-detect script directory and load config
SCRIPT_DIR = Path(__file__).resolve().parent
CONFIG_FILE = SCRIPT_DIR / 'config.env'
load_dotenv(dotenv_path=CONFIG_FILE)


def resolve_file_path(file_path_str: str) -> str:
    """
    Resolve file paths relative to script directory.
    
    Args:
        file_path_str: Path string from environment variable
        
    Returns:
        Absolute path as string
    """
    path = Path(file_path_str)
    if not path.is_absolute():
        path = SCRIPT_DIR / path
    return str(path)


def snowflake_connection_setup():
    """
    Load Snowflake configuration from environment variables.
    
    Returns:
        Dictionary with Snowflake connection parameters
    """
    config = {
        "SNOWFLAKE_ACCOUNT": os.getenv("SNOWFLAKE_ACCOUNT"),
        "SNOWFLAKE_USER": os.getenv("SNOWFLAKE_USER"),
        "SNOWFLAKE_PASSWORD": os.getenv("SNOWFLAKE_PASSWORD"),
        "SNOWFLAKE_WAREHOUSE": os.getenv("SNOWFLAKE_WAREHOUSE"),
        "SNOWFLAKE_DATABASE": os.getenv("SNOWFLAKE_DATABASE"),
        "SNOWFLAKE_ROLE": os.getenv("SNOWFLAKE_ROLE"),
        "SNOWFLAKE_SCHEMA": os.getenv("SNOWFLAKE_SCHEMA")
    }
    return config


if __name__ == "__main__":
    logging.info("Starting Snowflake pipeline")
    config = snowflake_connection_setup()
    snf_client = SnowflakeManager(config)
    snf_client.create_session()
    
    # Resolve snowflake_objects.json path dynamically
    snowflake_objects_path = resolve_file_path(
        os.getenv("SNOWFLAKE_OBJECTS_JSON_PATH", "snowflake_objects.json")
    )
    snf_objects = snf_client.extract_snowflake_objects_from_json(snowflake_objects_path)
    
    snf_client.bronze_layer_object_creation(snf_objects)
    snf_client.silver_layer_object_creation(snf_objects)
    snf_client.gold_layer_object_creation(snf_objects, config)

    # Execute only once since it is a dynamic table in the gold layer and it will be 
    # updated with the new metrics in the silver layer``

    # Extracted unique tickers from the gold layer and export them to a CSV file
    snf_client.export_unique_gold_layer_tickers(snf_objects)

    snf_client.add_ai_stock_summaries(snf_objects)
    snf_client.close_session()
    logging.info("Snowflake pipeline completed")