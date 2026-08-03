from pathlib import Path
import uuid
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
        JSON response with stock data, or None if the symbol cannot be fetched.
    """
    max_retries = int(os.getenv("MAX_RETRIES"))
    for attempt in range(1, max_retries + 1):
        try:
            logging.info(f"Fetching data for {symbol}: attempt {attempt}/{max_retries}")
            url = os.getenv("ALPHA_VANTAGE_URL").replace("demo", os.getenv("ALPHA_VANTAGE_KEY")).replace("IBM", symbol)
            response = requests.get(url)
            response_json = response.json()
            if response.status_code == 200 and len(response_json) > 0:
                if isinstance(response_json, dict) and any(key in response_json for key in ["Information", "Note", "Error Message"]):
                    logging.warning(f"Alpha Vantage returned a warning for {symbol}: {response_json}")
                else:
                    response_json = dict(response_json)
                    response_json["Source"] = "Alpha Vantage"
                    response_json["RawDataIngestedAt"] = datetime.now().isoformat()
                    return response_json
            else:
                logging.warning(f"Alpha Vantage returned unexpected status for {symbol}: {response.status_code}")
        except Exception as e:
            logging.error(f"Error occurred while fetching data for {symbol} on attempt {attempt}: {e}")

        if attempt < max_retries:
            delay = int(os.getenv("API_REQUEST_DELAY", "13")) * (2 ** (attempt - 1))
            logging.warning(f"Retrying {symbol} in {delay}s...")
            time.sleep(delay)
            logging.info(f"--- Retry attempt {attempt+1} starting for {symbol} ---")
        else:
            logging.error(f"Max retries reached for {symbol}; skipping symbol.")
            return None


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

def generate_batch_id():
    """
    Generate a unique batch ID using UUID4.
    To identify each batch of stock data fetched, a unique batch ID is generated using the UUID4 algorithm. 
    This ensures that each batch can be uniquely identified and tracked throughout the data pipeline.
    """
    return str(uuid.uuid4().hex[:8]) 


def generate_batch_stock_ndjson(consolidated_financial_stock_metrics, batch_id):
    """
    Generate NDJSON file for a batch of stock metrics.

    """
    current_time_stamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    target_dir = Path(resolve_file_path(os.getenv("RAW_STOCK_DATA_DIR_PATH")))
    target_dir.mkdir(parents=True, exist_ok=True)
    target_file_path = target_dir / f"stocks_{batch_id}_{current_time_stamp}.ndjson"
    
    with open(target_file_path, 'w') as f:
        for stock_metric in consolidated_financial_stock_metrics:
            stock_metric["BatchID"] = batch_id
            stock_metric["BatchTimestamp"] = datetime.now().isoformat()
            json.dump(stock_metric, f)
            f.write('\n')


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
            if stock_data is None:
                logging.warning(f"Skipping {ticker} because no valid data was returned")
                continue
            consolidated_financial_stock_metrics.append(stock_data)
        
        end_time = datetime.now()
        logging.info(f"Finished fetching stock data... {end_time}")
        logging.info(f"Duration of data fetching: {(end_time - start_time).total_seconds()} seconds")
        logging.info(f"Total stocks fetched: {len(consolidated_financial_stock_metrics)}")
        logging.info("Some stocks are not fetched due to API rate limits or repeated warnings")

        if consolidated_financial_stock_metrics:
            generate_batch_stock_ndjson(consolidated_financial_stock_metrics, generate_batch_id())
        else:
            logging.warning("No stock metrics were written because all symbols failed to fetch.")


    except Exception as e:
        logging.error(f"An error occurred: {e}") 
    
    finally:
        logging.info("Stock data pipeline execution completed")
        