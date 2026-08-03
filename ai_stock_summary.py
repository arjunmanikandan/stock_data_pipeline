import yfinance as yf
import pandas as pd
import os
import yaml
import logging
from dotenv import load_dotenv
from pathlib import Path
from datetime import datetime
from llm_model import generate_llm_response

# Configure logging
LOG_FORMAT = '%(asctime)s - %(name)s - %(levelname)s - [%(funcName)s:%(lineno)d] - %(message)s'
logging.basicConfig(
    level=logging.INFO,
    format=LOG_FORMAT,
    handlers=[
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / 'config.env')

# Load file paths from config.env
tickers_csv_path = BASE_DIR / os.getenv("AI_TICKERS_CSV_PATH")

# Define the income_metrics we want to extract
income_metrics = [
    "Total Revenue",
    "Gross Profit",
    "Operating Income",
    "EBITDA",
    "Interest Expense",
    "Pretax Income",
    "Net Income",
    "Diluted EPS"
]

balance_sheet_metrics = [
    "Total Assets",
    "Cash And Cash Equivalents",
    "Total Debt",
    "Current Liabilities",
    "Current Assets",
    "Stockholders Equity",
    "Retained Earnings",
    "Net Debt"
]

cash_flow_metrics = [
    "Operating Cash Flow",
    "Capital Expenditure",
    "Free Cash Flow",
    "Change In Working Capital",
    "Repayment Of Debt",
    "Repurchase Of Capital Stock"
]

def convert_df_to_yaml(df, ticker=None):
    """
    Convert a DataFrame with MultiIndex to a human-readable YAML format.
    
    Args:
        df: DataFrame with MultiIndex rows
        ticker: Optional ticker symbol to include in the output
    
    Returns:
        str: Formatted YAML string
    """
    # 1. Convert the MultiIndex rows into a nested Python dictionary
    nested_dict = {}
    
    # Add ticker information at the top level if provided
    if ticker:
        nested_dict["Ticker"] = ticker
    
    for (parent, child), row in df.iterrows():
        if parent not in nested_dict:
            nested_dict[parent] = {}
        
        # Convert row data, handling datetime columns
        row_dict = {}
        for col, val in row.items():
            # Skip Ticker column as we already added it at the top level
            if col == "Ticker":
                continue
            # Convert Timestamp to string for better readability (YYYY-MM-DD format)
            col_str = col.strftime('%Y-%m-%d') if hasattr(col, 'strftime') else str(col)
            # Convert NaN to None for cleaner YAML, round floats to 2 decimal places
            if pd.isna(val):
                row_dict[col_str] = None
            else:
                row_dict[col_str] = round(float(val), 2)
        
        nested_dict[parent][child] = row_dict
    
    # 2. Convert to clean, human-readable YAML with proper formatting
    stock_data_yaml = yaml.dump(
        nested_dict,
        default_flow_style=False,
        sort_keys=False,
        allow_unicode=True,
        indent=2,
        width=120
    )
    
    return stock_data_yaml


def extract_financial_data():
    try:
        logger.info(f"Extracting financial data for tickers...")
        financial_data = []

        if not tickers_csv_path.exists():
            raise FileNotFoundError(f"Tickers file not found: {tickers_csv_path}")
        
        tickers_df = pd.read_csv(tickers_csv_path, header=0)
        tickers = tickers_df["SYMBOL"].tolist()

        for ticker in tickers:
            try:
                ticker_obj = yf.Ticker(ticker)
                income_df = ticker_obj.income_stmt
                balance_sheet_df = ticker_obj.balance_sheet
                cashflow_df = ticker_obj.cashflow

                # Extract rows with specific string indexes
                income_statement = income_df.loc[income_df.index.isin(income_metrics)]
                balance_sheet = balance_sheet_df.loc[balance_sheet_df.index.isin(balance_sheet_metrics)]
                cash_flow_statement = cashflow_df.loc[cashflow_df.index.isin(cash_flow_metrics)]

                # Validate that we have data before processing
                if income_statement.empty and balance_sheet.empty and cash_flow_statement.empty:
                    logger.warning(f"No financial data found for ticker {ticker}. Skipping.")
                    continue

                # Combine dataframes with hierarchical index (clean output)
                dfs = [
                    income_statement,
                    balance_sheet,
                    cash_flow_statement
                ]

                combined_df = pd.concat(dfs, keys=["Income Statement", "Balance Sheet", "Cash Flow"], sort=False)
                
                # Add ticker as a column to ensure ticker is always associated with financial data
                combined_df.insert(0, "Ticker", ticker)
                
                df_dict = {
                    "ticker": ticker,
                    "financial_data": combined_df
                }

                financial_data.append(df_dict)
                logger.info(f"Successfully extracted financial data for {ticker}")
            
            except Exception as e:
                logger.error(f"Failed to extract data for {ticker}: {str(e)}")
                continue
        
        logger.info(f"Extracted financial data for {len(financial_data)}/{len(tickers)} tickers")
        return financial_data

    except Exception as e:
        logger.error(f"Error during financial data extraction: {str(e)}", exc_info=True)
        raise


def generate_ai_summary(ticker, financial_df, prompt, stock_analyst):
    try:
        # Convert financial data to YAML with ticker information
        yaml_output = convert_df_to_yaml(financial_df, ticker=ticker)
        response = generate_llm_response(yaml_output, prompt)
        model_used = os.getenv("MODEL_NAME", "Unknown Model")
        logger.info(f"Generated summary for {ticker} using {model_used}")
        stock_analyst.append({"ticker_symbol": ticker, "llm_response": response, "model_used": model_used})

    except Exception as e:
        logger.error(f"Failed to generate summary for {ticker}: {str(e)}")
        raise


def read_llm_prompt():
    try:
        prompt_path = os.getenv("LLM_PROMPT_PATH")
        
        if not os.path.exists(prompt_path):
            raise FileNotFoundError(f"Prompt file not found: {prompt_path}")
        
        with open(prompt_path, "r") as file:
            prompt = file.read()
        
        return prompt
    
    except Exception as e:
        logger.error(f"Error reading LLM prompt: {str(e)}")
        raise


def main():

    start_time = datetime.now()
    logger.info("="*80)
    logger.info(f"Starting AI Stock Summary Generation - {start_time.isoformat()}")
    logger.info("="*80)
    
    stock_analyst = []
    
    # Load prompt
    prompt = read_llm_prompt()
    
    # Extract financial data
    consolidated_financial_data = extract_financial_data()
    
    if not consolidated_financial_data:
        logger.error("No financial data extracted. Exiting.")
        raise ValueError("No financial data was extracted")
    
    # Generate AI summaries
    for stock in consolidated_financial_data:
        try:
            ticker = stock["ticker"]
            financial_df = stock["financial_data"]
            generate_ai_summary(ticker, financial_df, prompt, stock_analyst)
            
        except Exception as e:
            logger.error(f"Error processing {ticker}: {str(e)}")
            continue
    
    # Log results
    logger.info("="*80)
    logger.info(f"Successfully generated summaries for {len(stock_analyst)} tickers")
    logger.info("="*80)
    
    end_time = datetime.now()
    duration = (end_time - start_time).total_seconds()
    logger.info(f"Execution completed in {duration:.2f} seconds")

    return stock_analyst


if __name__ == "__main__":
    try:
        stock_analyst = main()
        print(stock_analyst)

    except Exception as e:
        logger.error(f"Script failed: {str(e)}", exc_info=True)
        raise
    
    finally:
        logger.info("Script execution finished")