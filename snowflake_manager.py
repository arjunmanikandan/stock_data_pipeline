import json
import os
from pathlib import Path
from snowflake.snowpark import Session as SnowflakeSession
from ai_stock_summary import main
import logging

# Helper function to resolve file paths (convert relative paths to absolute)
def resolve_file_path(file_path_str: str, base_dir: Path = None) -> Path:
    """
    Resolve file paths relative to the script directory if they are relative paths.
    
    Args:
        file_path_str: Path string from environment variable
        base_dir: Base directory for resolving relative paths. Defaults to the directory of this script.
        
    Returns:
        Resolved Path object
    """
    if base_dir is None:
        base_dir = Path(__file__).resolve().parent
    
    path = Path(file_path_str)
    if not path.is_absolute():
        path = base_dir / path
    return path

class SnowflakeManager:
    def __init__(self, config):
        self.config = config

        try:
            self.session = self.create_session()
            logging.info("Created Snowflake session with the provided parameters.")

        except Exception as e:
            logging.info(f"Failed due to {e}")
    

    @staticmethod
    def extract_snowflake_objects_from_json(file_path):
        with open(file_path, 'r') as file:
            snowflake_objects = json.load(file)
        return snowflake_objects

    def create_session(self):
        connection_parameters = {
            "account": self.config["SNOWFLAKE_ACCOUNT"],
            "user": self.config["SNOWFLAKE_USER"],
            "password": self.config["SNOWFLAKE_PASSWORD"],
            "warehouse": self.config["SNOWFLAKE_WAREHOUSE"],
            "database": self.config["SNOWFLAKE_DATABASE"],
            "role": self.config["SNOWFLAKE_ROLE"],
            "schema": self.config["SNOWFLAKE_SCHEMA"]
        }
        return SnowflakeSession.builder.configs(connection_parameters).create()

    def close_session(self):
        if hasattr(self, 'session') and self.session:
            self.session.close()
            logging.info("Snowflake session closed.")

# Bronze layer: Creates Snowflake objects and loads raw data into tables
    def bronze_layer_object_creation(self, snowflake_objects):
        # Create database, schema, and stage for raw data storage

        #Warehouse credits are not consumed if the database, schema, and stage already exist, so we can safely 
        # use "IF NOT EXISTS" in our SQL statements to avoid unnecessary resource usage and potential errors.

        try:
            database_creation = self.session.sql(f"""
            CREATE DATABASE IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}
            """).collect()
            logging.info("Created database for raw data storage.")

            schema_creation = self.session.sql(f"""
            CREATE SCHEMA IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}
            """).collect()      
            logging.info("Created schema for raw data storage.")

            stage_creation = self.session.sql(f"""
            CREATE STAGE IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.
            {snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}
            """).collect()
            logging.info("Created stage for raw data storage.")

            file_format_creation  = self.session.sql(
                f"""
                CREATE FILE FORMAT IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.
            {snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}
                    TYPE = 'JSON' 
                """
            ).collect()

            logging.info("Created file format for raw json data.")

            # Loading data into the stage with resolved absolute path
            raw_data_path = resolve_file_path(os.getenv('RAW_STOCK_DATA_JSON_PATH'))
            self.session.file.put(
            f"{raw_data_path}",
            f"@{snowflake_objects['BRONZE_LAYER']['DATABASE_NAME']}.{snowflake_objects['BRONZE_LAYER']['SCHEMA_NAME']}.{snowflake_objects['BRONZE_LAYER']['STAGE_NAME']}/",
            auto_compress=False,
            overwrite=True
        )
            
            logging.info("Loaded raw data into the stage.")


            #Check the number of columns in the JSON file to determine the appropriate table structure.
            json_file_path = os.getenv("RAW_STOCK_DATA_JSON_PATH")
            json_file_name = json_file_path.split("\\")[-1]
            
            columns = self.session.sql(f"""
            SELECT COUNT(*)
            FROM TABLE(
            INFER_SCHEMA(
            LOCATION    => '@{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}/{json_file_name}',
            FILE_FORMAT => '{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}'
            )
            )
            """).collect()


            #Creating table structure based on the json file
            self.session.sql(f"""
                CREATE OR REPLACE TABLE {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}
                USING TEMPLATE (
                    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
                    FROM TABLE(
                        INFER_SCHEMA(
                            LOCATION    => '@{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}/{json_file_name}',
                            FILE_FORMAT => '{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}'
                        )
                    )
                )
            """).collect()

            logging.info("Created table structure based on the JSON file.")


            #Copy raw data from the stage to the table
            self.session.sql(f"""
                COPY INTO {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}
                FROM @{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}/{json_file_name}
                FILE_FORMAT = (FORMAT_NAME = '{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}')
                ON_ERROR = 'CONTINUE'
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
            """).collect()

            logging.info("Copied raw data from the stage to the table.")


            #Total rows loaded into the table
            total_rows = self.session.sql(f"""
            SELECT COUNT(*) FROM {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}
            """).collect()

            total_columns = self.session.sql(f"""
            SELECT COUNT(*) FROM 
            {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}' AND TABLE_NAME = '{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}'
            """).collect()

            logging.info(f"Total rows loaded into the table: {total_rows[0][0]}")
            logging.info(f"Total columns in the table: {total_columns[0][0]}")

            total_symbols = self.session.sql(f"""  
            SELECT DISTINCT "Symbol" FROM {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}
            """).collect()

            logging.info(f"Unique symbols in the table: {[row[0] for row in total_symbols]}")
            logging.info(f"Total unique symbols in the table: {len(total_symbols)}")

        except Exception as e:
            logging.info(f"Failed due to {e}")
        
        finally:
            logging.info("Bronze Layer Executed")
    

    def silver_layer_object_creation(self, snowflake_objects):
      
        try:
            schema_creation = self.session.sql(f"""
            CREATE SCHEMA IF NOT EXISTS {snowflake_objects["SILVER_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["SILVER_LAYER"]["SCHEMA_NAME"]}
            """).collect()      
            logging.info("Created silver layer schema for cleaning and transforming data.")

            # Load bronze table
            bronze_df = self.session.table(
                f"""{snowflake_objects['BRONZE_LAYER']['DATABASE_NAME']}.{snowflake_objects['BRONZE_LAYER']['SCHEMA_NAME']}.{snowflake_objects['BRONZE_LAYER']['TABLE_NAME']}""")
            
            logging.info("Loaded bronze layer table into a DataFrame for transformation.")

            #  To perform data transformations and cleaning, we need to analyze the data types of the columns 
            # in the bronze layer table.
            #  We will check if the columns that are currently stored as VARCHAR in the bronze 
            # layer can be converted to more appropriate data types such as DOUBLE or DATE based on the content of the columns.

            table_fqn = f"{snowflake_objects['BRONZE_LAYER']['DATABASE_NAME']}.{snowflake_objects['BRONZE_LAYER']['SCHEMA_NAME']}.{snowflake_objects['BRONZE_LAYER']['TABLE_NAME']}"

            bronze_schema_df = self.session.sql(f"""
                SELECT COLUMN_NAME, DATA_TYPE
                FROM {snowflake_objects['BRONZE_LAYER']['DATABASE_NAME']}.INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = '{snowflake_objects['BRONZE_LAYER']['SCHEMA_NAME']}'
                AND TABLE_NAME = '{snowflake_objects['BRONZE_LAYER']['TABLE_NAME']}'
            """).collect()

            select_exprs = []

            for row in bronze_schema_df:

                col = row["COLUMN_NAME"]
                dtype = row["DATA_TYPE"].upper()
                quoted_col = f'"{col}"'

                # -----------------------------
                # 1. Always keep DATE
                # -----------------------------
                if dtype == "DATE":
                    select_exprs.append(quoted_col)
                    continue

                # -----------------------------
                # 2. Only evaluate TEXT columns for numeric conversion
                # -----------------------------
                if dtype in ("TEXT", "VARCHAR", "STRING", "CHAR", "CHARACTER"):

                    numeric_ratio = self.session.sql(f"""
                        SELECT
                            COUNT_IF(TRY_TO_DOUBLE({quoted_col}) IS NOT NULL) /
                            NULLIF(COUNT(*), 0)
                        FROM {table_fqn}
                    """).collect()[0][0]

                    # Only convert if MOST values are numeric
                    if numeric_ratio and numeric_ratio >= 0.9:
                        select_exprs.append(f"TRY_TO_DOUBLE({quoted_col}) AS {quoted_col}")
                    else:
                        select_exprs.append(quoted_col)

                    continue

                # -----------------------------
                # 3. fallback
                # -----------------------------
                select_exprs.append(quoted_col)

            final_query = f"""
            SELECT
                {", ".join(select_exprs)}
            FROM {table_fqn}
            """


            silver_df = self.session.sql(final_query)

            silver_df = silver_df.dropDuplicates()
            
            silver_df.write.mode("overwrite").save_as_table(
                f"{snowflake_objects['SILVER_LAYER']['DATABASE_NAME']}.{snowflake_objects['SILVER_LAYER']['SCHEMA_NAME']}.{snowflake_objects['SILVER_LAYER']['TABLE_NAME']}"
            )

            logging.info("Created silver layer table with cleaned and transformed data.")
            logging.info("Silver layer object creation completed successfully.")
            logging.info(f"Total rows in the silver layer table: {silver_df.count()}")
            logging.info(f"Total columns in the silver layer table: {len(silver_df.columns)}")

            # Added new metrics to the stock data
            silver_metrics_df = self.session.sql(f"""
            SELECT
                SL_DATA.*,

                -- METRIC 1 : ESTIMATED CURRENT PRICE
                ROUND("EPS" * "PERatio", 2)
                    AS "EstimatedCurrentPrice",

                -- METRIC 2 : GRAHAM NUMBER
                CASE
                    WHEN "EPS" > 0 AND "BookValue" > 0
                    THEN ROUND(SQRT(22.5 * "EPS" * "BookValue"), 2)
                    ELSE NULL
                END
                    AS "GrahamNumber",

                -- METRIC 3 : MARGIN OF SAFETY (%)
                CASE
                    WHEN "EPS" > 0 AND "BookValue" > 0
                    THEN ROUND(
                            (SQRT(22.5 * "EPS" * "BookValue") - ("EPS" * "PERatio"))
                            / NULLIF(SQRT(22.5 * "EPS" * "BookValue"), 0) * 100,
                        2)
                    ELSE NULL
                END
                    AS "MarginOfSafetyPct",

                -- METRIC 4 : ANALYST UPSIDE POTENTIAL (%)
                ROUND(
                    ("AnalystTargetPrice" - ("EPS" * "PERatio"))
                    / NULLIF(("EPS" * "PERatio"), 0) * 100,
                2)
                    AS "AnalystUpsidePct",

                -- METRIC 5 : ANALYST CONSENSUS SCORE (1–5)
                CASE
                    WHEN ("AnalystRatingStrongBuy" + "AnalystRatingBuy"
                        + "AnalystRatingHold" + "AnalystRatingSell"
                        + "AnalystRatingStrongSell") = 0
                    THEN NULL
                    ELSE ROUND(
                        TRY_CAST(
                            ("AnalystRatingStrongBuy"  * 5)
                            + ("AnalystRatingBuy"        * 4)
                            + ("AnalystRatingHold"       * 3)
                            + ("AnalystRatingSell"       * 2)
                            + ("AnalystRatingStrongSell" * 1)
                        AS FLOAT)
                        / NULLIF(
                            "AnalystRatingStrongBuy" + "AnalystRatingBuy"
                            + "AnalystRatingHold"      + "AnalystRatingSell"
                            + "AnalystRatingStrongSell",
                        0),
                    2)
                END
                    AS "AnalystConsensusScore",

                -- METRIC 6 : ANALYST BUY RATIO (%)
                ROUND(
                    TRY_CAST("AnalystRatingStrongBuy" + "AnalystRatingBuy" AS FLOAT)
                    / NULLIF(
                        "AnalystRatingStrongBuy" + "AnalystRatingBuy"
                        + "AnalystRatingHold"      + "AnalystRatingSell"
                        + "AnalystRatingStrongSell",
                    0) * 100,
                2)
                    AS "AnalystBuyRatioPct",

                -- METRIC 7 : 52-WEEK RANGE POSITION (%)
                ROUND(
                    (("EPS" * "PERatio") - "52WeekLow")
                    / NULLIF("52WeekHigh" - "52WeekLow", 0) * 100,
                2)
                    AS "WeekRangePositionPct",

                -- METRIC 8 : DISTANCE FROM 52-WEEK HIGH (%)
                ROUND(
                    (("EPS" * "PERatio") - "52WeekHigh")
                    / NULLIF("52WeekHigh", 0) * 100,
                2)
                    AS "DistanceFrom52WHighPct",

                -- METRIC 9 : GOLDEN / DEATH CROSS SIGNAL
                CASE
                    WHEN "50DayMovingAverage" >  "200DayMovingAverage" * 1.02
                        THEN 'Golden Cross — Bullish'
                    WHEN "50DayMovingAverage" <  "200DayMovingAverage" * 0.98
                        THEN 'Death Cross — Bearish'
                    ELSE     'Neutral — MAs Converging'
                END
                    AS "MACrossSignal",

                -- METRIC 10 : PRICE vs 200-DAY MA VARIANCE (%)
                ROUND(
                    (("EPS" * "PERatio") - "200DayMovingAverage")
                    / NULLIF("200DayMovingAverage", 0) * 100,
                2)
                    AS "PriceVs200DMAVariancePct",

                -- METRIC 11 : EARNINGS YIELD (%)
                ROUND(
                    1.0 / NULLIF("PERatio", 0) * 100,
                2)
                    AS "EarningsYieldPct",

                -- METRIC 12 : TRAILING vs FORWARD PE SPREAD
                ROUND("PERatio" - "ForwardPE", 2)
                    AS "PESpread_TrailingMinusForward",

                -- METRIC 13 : DIVIDEND PAYOUT RATIO (%)
                CASE
                    WHEN "EPS" > 0
                    THEN ROUND("DividendPerShare" / "EPS" * 100, 2)
                    ELSE NULL
                END
                    AS "DividendPayoutRatioPct",

                -- METRIC 14 : DIVIDEND COVERAGE RATIO
                CASE
                    WHEN "DividendPerShare" > 0
                    THEN ROUND("EPS" / "DividendPerShare", 2)
                    ELSE NULL
                END
                    AS "DividendCoverageRatio",

                -- METRIC 15 : GROSS MARGIN (%)
                ROUND(
                    TRY_CAST("GrossProfitTTM" AS FLOAT)
                    / NULLIF(TRY_CAST("RevenueTTM" AS FLOAT), 0) * 100,
                2)
                    AS "GrossMarginPct",

                -- METRIC 16 : EBITDA MARGIN (%)
                ROUND(
                    TRY_CAST("EBITDA" AS FLOAT)
                    / NULLIF(TRY_CAST("RevenueTTM" AS FLOAT), 0) * 100,
                2)
                    AS "EBITDAMarginPct",

                -- METRIC 17 : REVENUE PER SHARE (Derived)
                ROUND(
                    TRY_CAST("RevenueTTM" AS FLOAT)
                    / NULLIF(TRY_CAST("SharesOutstanding" AS FLOAT), 0),
                2)
                    AS "RevenuePerShareDerived",

                -- METRIC 18 : ENTERPRISE VALUE ESTIMATED
                ROUND(
                    TRY_CAST("RevenueTTM" AS FLOAT) * "EVToRevenue",
                0)
                    AS "EnterpriseValueEstimated",

                -- METRIC 19 : FLOAT RATIO (%)
                ROUND(
                    TRY_CAST("SharesFloat" AS FLOAT)
                    / NULLIF(TRY_CAST("SharesOutstanding" AS FLOAT), 0) * 100,
                2)
                    AS "FloatRatioPct",

                -- METRIC 20 : TOTAL SMART-MONEY OWNERSHIP (%)
                ROUND("PercentInsiders" + "PercentInstitutions", 3)
                    AS "TotalSmartMoneyOwnershipPct",

                -- METRIC 21 : ROIC PROXY (%)
                ROUND(
                    ("ProfitMargin" * TRY_CAST("RevenueTTM" AS FLOAT))
                    / NULLIF(TRY_CAST("MarketCapitalization" AS FLOAT), 0) * 100,
                2)
                    AS "ROICProxyPct",

                -- METRIC 22 : BETA-ADJUSTED EARNINGS GROWTH
                CASE
                    WHEN "Beta" > 0
                    THEN ROUND("QuarterlyEarningsGrowthYOY" / "Beta", 4)
                    ELSE NULL
                END
                    AS "BetaAdjustedEarningsGrowth",

                -- METRIC 23 : QUALITY COMPOSITE SCORE (0–100)
                ROUND(
                    (
                        ("ReturnOnEquityTTM" * 0.30)
                        + ("ReturnOnAssetsTTM" * 0.20)
                        + (TRY_CAST("GrossProfitTTM" AS FLOAT)
                        / NULLIF(TRY_CAST("RevenueTTM" AS FLOAT), 0) * 0.25)
                        + ("ProfitMargin"      * 0.25)
                    ) * 100,
                2)
                    AS "QualityCompositeScore",

                -- METRIC 24 : VALUATION COMPOSITE MULTIPLE (lower = cheaper)
                ROUND(
                    (
                        COALESCE("PERatio",              0) * 0.30
                        + COALESCE("PriceToBookRatio",     0) * 0.20
                        + COALESCE("PriceToSalesRatioTTM", 0) * 0.25
                        + COALESCE("EVToEBITDA",           0) * 0.25
                    ),
                2)
                    AS "ValuationCompositeMultiple",

                -- METRIC 25 : MOMENTUM SCORE
                ROUND(
                    (
                        ((("EPS" * "PERatio") - "52WeekLow")   / NULLIF("52WeekLow",  0) * 100)
                        - (("52WeekHigh"  - ("EPS" * "PERatio")) / NULLIF("52WeekHigh", 0) * 100)
                    ),
                2)
                    AS "MomentumScore",

                -- METRIC 26 : RISK-ADJUSTED DIVIDEND YIELD
                CASE
                    WHEN "Beta" > 0
                    THEN ROUND("DividendYield" / "Beta", 4)
                    ELSE NULL
                END
                    AS "RiskAdjustedDividendYield",

                -- METRIC 27 : GROWTH vs VALUE CLASSIFICATION
                CASE
                    WHEN "PEGRatio" < 1   AND "PERatio" < 20  THEN 'Deep Value'
                    WHEN "PEGRatio" < 1   AND "PERatio" >= 20 THEN 'GARP — Growth at Reasonable Price'
                    WHEN "PEGRatio" BETWEEN 1 AND 2           THEN 'Fairly Valued Growth'
                    WHEN "PEGRatio" > 2   AND "PERatio" < 25  THEN 'Value Trap Risk'
                    WHEN "PEGRatio" > 2   AND "PERatio" >= 25 THEN 'Expensive Growth'
                    ELSE 'Unclassified'
                END
                    AS "GrowthValueClassification",

                -- METRIC 28 : BETA RISK CLASSIFICATION
                CASE
                    WHEN "Beta" < 0.5               THEN 'Ultra Defensive'
                    WHEN "Beta" BETWEEN 0.5 AND 0.8 THEN 'Defensive'
                    WHEN "Beta" BETWEEN 0.8 AND 1.2 THEN 'Market Neutral'
                    WHEN "Beta" BETWEEN 1.2 AND 1.6 THEN 'Aggressive'
                    WHEN "Beta" > 1.6               THEN 'High Speculative'
                    ELSE 'Unknown'
                END
                    AS "BetaRiskClassification"

            FROM {snowflake_objects['SILVER_LAYER']['DATABASE_NAME']}.{snowflake_objects['SILVER_LAYER']['SCHEMA_NAME']}.{snowflake_objects['SILVER_LAYER']['TABLE_NAME']} SL_DATA
               """)
        

            # The final silver layer table with the added metrics is saved as a new table in the silver layer schema.
            silver_metrics_df.write.mode("overwrite").save_as_table(f"{snowflake_objects['SILVER_LAYER']['DATABASE_NAME']}.{snowflake_objects['SILVER_LAYER']['SCHEMA_NAME']}.{snowflake_objects['SILVER_LAYER']['TRANSFORMED_TABLE_NAME']}")
            logging.info("Created silver layer table with added metrics.")

            silver_metrics_df_columns_count = len(silver_metrics_df.columns)
            silver_metrics_df_rows_count = silver_metrics_df.count()
            logging.info(f"Total rows in the silver layer table with metrics: {silver_metrics_df_rows_count}")
            logging.info(f"Total columns in the silver layer table with metrics: {silver_metrics_df_columns_count}")


        except Exception as e:
            logging.info(f"Failed due to {e}")
        
        finally:
            logging.info("Silver Layer Executed")

    def gold_layer_object_creation(self, snowflake_objects, config):
        try:
            # This is where we would create the gold layer objects such as aggregated tables, materialized views, or data marts based on the silver layer data.
            # The specific transformations and aggregations would depend on the business requirements and use cases for the stock data.

            gold_schema_creation = self.session.sql(f"""
            CREATE SCHEMA IF NOT EXISTS {snowflake_objects["GOLD_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["GOLD_LAYER"]["SCHEMA_NAME"]}
            """).collect()

            business_ready_table = self.session.sql(f"""
            CREATE OR REPLACE DYNAMIC TABLE {snowflake_objects['GOLD_LAYER']['DATABASE_NAME']}.{snowflake_objects['GOLD_LAYER']['SCHEMA_NAME']}.{snowflake_objects['GOLD_LAYER']['TABLE_NAME']}
            WAREHOUSE = {self.config["SNOWFLAKE_WAREHOUSE"]}    
            TARGET_LAG = '1 DAY'
            AS
            SELECT
            "Symbol",
            "Name",
            "Sector",
            "Industry",
            CASE
            WHEN "MarketCapitalization" >= 1e12 THEN '$' || ROUND("MarketCapitalization" / 1e12, 2) || 'T'
            WHEN "MarketCapitalization" >= 1e9  THEN '$' || ROUND("MarketCapitalization" / 1e9, 2) || 'B'
            WHEN "MarketCapitalization" >= 1e6  THEN '$' || ROUND("MarketCapitalization" / 1e6, 2) || 'M'
            WHEN "MarketCapitalization" >= 1e3  THEN '$' || ROUND("MarketCapitalization" / 1e3, 2) || 'K'
            ELSE '$' || "MarketCapitalization"
            END AS "MarketCapitalization",
            "PERatio",
            "ForwardPE",
            "PriceToBookRatio",
            "PriceToSalesRatioTTM",
            "PEGRatio",
            "MarginOfSafetyPct" AS "MarginOfSafetyPercentage",
            ROUND("ReturnOnEquityTTM" * 100, 2) AS "ReturnOnEquityTTMPercentage",
            ROUND("ReturnOnAssetsTTM" * 100, 2) AS "ReturnOnAssetsTTMPercentage",
            ROUND("OperatingMarginTTM" * 100, 2) AS "OperatingMarginTTMPercentage",
            "GrossMarginPct" AS "GrossMarginPercentage",
            "QualityCompositeScore",
            ROUND("QuarterlyRevenueGrowthYOY" * 100, 2) AS "QuarterlyRevenueGrowthYOYPercentage",
            ROUND("QuarterlyEarningsGrowthYOY" * 100, 2) AS "QuarterlyEarningsGrowthYOYPercentage",
            CASE
            WHEN "RevenueTTM" >= 1e12 THEN '$' || ROUND("RevenueTTM" / 1e12, 2) || 'T'
            WHEN "RevenueTTM" >= 1e9  THEN '$' || ROUND("RevenueTTM" / 1e9, 2) || 'B'
            WHEN "RevenueTTM" >= 1e6  THEN '$' || ROUND("RevenueTTM" / 1e6, 2) || 'M'
            WHEN "RevenueTTM" >= 1e3  THEN '$' || ROUND("RevenueTTM" / 1e3, 2) || 'K'
            ELSE '$' || "RevenueTTM"
            END AS "RevenueTTM",
            "MomentumScore",
            "MACrossSignal",
            "PriceVs200DMAVariancePct" AS "PriceVs200DMAVariancePercentage",
            "DistanceFrom52WHighPct" AS "DistanceFrom52WHighPercentage",
            ROUND("DividendYield" * 100, 2) AS "DividendYieldPercentage",
            "DividendCoverageRatio",
            "DividendPayoutRatioPct" AS "DividendPayoutRatioPercentage",
            "Beta",
            "BetaRiskClassification",
            "AnalystConsensusScore",
            "AnalystBuyRatioPct" AS "AnalystBuyRatioPercentage",
            "AnalystUpsidePct" AS "AnalystUpsidePercentage",
            "AnalystTargetPrice" AS "AnalystTargetPrice$",
            "GrowthValueClassification"

            FROM {snowflake_objects['SILVER_LAYER']['DATABASE_NAME']}.{snowflake_objects['SILVER_LAYER']['SCHEMA_NAME']}.{snowflake_objects['SILVER_LAYER']['TRANSFORMED_TABLE_NAME']}
            """).collect()


            logging.info("Gold layer object creation completed successfully.")
        
        except Exception as e:
            logging.info(f"Failed due to {e}")
        
        finally:
            logging.info("Gold Layer Executed")
    
    def add_ai_stock_summaries(self, snowflake_objects):
        try:

            schema = self.session.sql(f"""
            CREATE SCHEMA IF NOT EXISTS 
            {snowflake_objects['AI_LAYER']['DATABASE_NAME']}.{snowflake_objects['AI_LAYER']['SCHEMA_NAME']}
            """).collect()

            logging.info("Created AI layer schema for storing AI-generated stock summaries.")
            
            # main() function retuns a list of dictionaries with the stock summaries generated by the AI model for each ticker.
            
            ai_stock_summary_df = self.session.create_dataframe(main())
            ai_stock_summary_df.show()
            ai_stock_summary_df.write.mode("overwrite").save_as_table(f"{snowflake_objects['AI_LAYER']['DATABASE_NAME']}.{snowflake_objects['AI_LAYER']['SCHEMA_NAME']}.{snowflake_objects['AI_LAYER']['TABLE_NAME']}")
            
            self.session.sql(f"""
            
            CREATE OR REPLACE VIEW {snowflake_objects['GOLD_LAYER']['DATABASE_NAME']}.{snowflake_objects['GOLD_LAYER']['SCHEMA_NAME']}.{snowflake_objects['GOLD_LAYER']['VIEW_NAME']} AS
            SELECT 
            GOLD_LAYER.*,
            AI_LAYER.LLM_RESPONSE AS AiStockSummary,
            AI_LAYER.MODEL_USED AS LlmModelUsed,
            FROM {snowflake_objects['GOLD_LAYER']['DATABASE_NAME']}.{snowflake_objects['GOLD_LAYER']['SCHEMA_NAME']}.{snowflake_objects['GOLD_LAYER']['TABLE_NAME']} GOLD_LAYER    
            LEFT JOIN {snowflake_objects['AI_LAYER']['DATABASE_NAME']}.{snowflake_objects['AI_LAYER']['SCHEMA_NAME']}.{snowflake_objects['AI_LAYER']['TABLE_NAME']} AI_LAYER
            ON GOLD_LAYER."Symbol" = AI_LAYER.TICKER_SYMBOL
            """).collect()
            
            logging.info("AI-generated stock summaries have been added to the gold layer.")
        
        except Exception as e:
            logging.info(f"Failed due to {e}")
        
        finally:
            logging.info("AI Stock Summary Addition Executed")



















