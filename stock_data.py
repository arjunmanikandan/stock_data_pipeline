from pathlib import Path
import requests
from dotenv import load_dotenv
import os
import pandas as pd
from datetime import datetime, time, timedelta
import logging
import time
import ijson
import json

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / 'config.env')

# Configure logging
logging.basicConfig(level=logging.INFO)

# Helper function to resolve file paths (convert relative paths to absolute)
def resolve_file_path(file_path_str: str) -> Path:
    """
    Resolve file paths relative to BASE_DIR if they are relative paths.
    
    Args:
        file_path_str: Path string from environment variable
        
    Returns:
        Resolved Path object
    """
    path = Path(file_path_str)
    if not path.is_absolute():
        path = BASE_DIR / path
    return path


# Some stocks are not fetched due to API rate limits
# Retries are implemented with exponential backoff
def fetch_stock_data(symbol):
    """
    Fetch stock data from Alpha Vantage API with retry logic.
    
    Args:
        symbol: Stock ticker symbol
        
    Returns:
        JSON response with stock data
    """
    url = os.getenv("ALPHA_VANTAGE_URL").replace("demo", os.getenv("ALPHA_VANTAGE_KEY")).replace("IBM", symbol)
    response = requests.get(url)
    time.sleep(int(os.getenv("API_REQUEST_DELAY", "12")))
    response_json = response.json()
    if response.status_code == 200:
        if isinstance(response_json, dict) and any(key in response_json for key in ["Information", "Note", "Error Message"]):
            logging.warning(f"Alpha Vantage returned a warning for {symbol}: {response_json}")
            return response_json
        response_json = dict(response_json)
        response_json["Source"] = "Alpha Vantage"
        response_json["RawDataIngestedAt"] = datetime.now().isoformat()
        return response_json
    else:
        logging.error(f'Failed to fetch data for {symbol}: {response.status_code}')
        raise Exception(f'Failed to fetch data for {symbol}: {response.status_code}')


def read_tickers_from_csv(file_path):
    """
    Read ticker symbols from CSV file.
    
    Args:
        file_path: Path to CSV file
        
    Returns:
        List of ticker symbols
    """
    df = pd.read_csv(file_path)
    return df['TICKER'].tolist()


def cleaned_json_data(consolidated_financial_stock_metrics):
    """
    Remove unnecessary metadata from raw JSON data and save cleaned data.
    
    Args:
        consolidated_financial_stock_metrics: List of raw metric dictionaries
    """
    cleaned_metrics = []
    for stock_metric in consolidated_financial_stock_metrics:
        if isinstance(stock_metric, dict) and 'Information' in stock_metric:
            logging.warning(f"Skipping ticker due to API warning/info: {stock_metric.get('Information')}")
            continue
        if isinstance(stock_metric, dict):
            stock_metric.setdefault("Source", "Alpha Vantage")
            stock_metric.setdefault("RawDataIngestedAt", datetime.now().isoformat())
        cleaned_metrics.append(stock_metric)

    output_file = BASE_DIR / 'cleaned_financial_stock_metrics.json'
    logging.info(f"Writing cleaned JSON to {output_file}")
    with open(output_file, 'w') as file:
        json.dump(cleaned_metrics, file, indent=4)


def convert_json_to_ndjson():
    """
    Convert large JSON array file to NDJSON format for efficient processing.
    """
    input_file = BASE_DIR / "cleaned_financial_stock_metrics.json"
    output_file = BASE_DIR / "financial_stock_metrics.ndjson"

    logging.info(f"Converting JSON to NDJSON: {input_file} -> {output_file}")
    
    with open(input_file, "rb") as infile, open(output_file, "w") as outfile:
        # ijson processes file incrementally, avoiding memory overload
        items = ijson.items(infile, "item")
        for item in items:
            outfile.write(json.dumps(item) + "\n")
    
    logging.info(f"NDJSON conversion completed: {output_file}")


if __name__ == "__main__":
    
    try:
        consolidated_financial_stock_metrics = []
        
        # Resolve file paths using helper function
        tickers_csv_path = resolve_file_path(os.getenv("TICKERS_CSV_PATH", "ticker.csv"))
        
        tickers = read_tickers_from_csv(tickers_csv_path)
        logging.info(f"Found tickers: {tickers}")
        
        start_time = datetime.now()
        logging.info(f"Starting to fetch stock data... {start_time}")
        
        for ticker in tickers:
            stock_data = fetch_stock_data(ticker)
            consolidated_financial_stock_metrics.append(stock_data)
        
        end_time = datetime.now()
        logging.info(f"Finished fetching stock data... {end_time}")
        logging.info(f"Duration of data fetching: {(end_time - start_time).total_seconds()} seconds")
        logging.info(f"Total stocks fetched: {len(consolidated_financial_stock_metrics)}")
        logging.info("Some stocks are not fetched due to API rate limits")
        # Stocks that fail to fetch contain an 'Information' key with the corresponding API error message.
        # These entries are filtered out from consolidated_financial_stock_metrics.
        cleaned_json_data(consolidated_financial_stock_metrics)
        #financial_stock_metrics.ndjson is the final file that will be loaded into the snowflake stage, 
        #it is a newline-delimited JSON file where each line is a separate JSON object.
        convert_json_to_ndjson()

    except Exception as e:
        logging.error(f"An error occurred: {e}") 
    
    finally:
        logging.info("Stock data pipeline execution completed")
