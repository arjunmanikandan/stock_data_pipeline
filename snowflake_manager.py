import csv
import json
import os
from pathlib import Path
from dotenv import load_dotenv
from snowflake.snowpark import Session as SnowflakeSession
from ai_stock_summary import main
import logging

# Auto-detect script directory and load config
SCRIPT_DIR = Path(__file__).resolve().parent
CONFIG_FILE = SCRIPT_DIR / 'config.env'
load_dotenv(dotenv_path=CONFIG_FILE)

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

        except Exception:
            logging.exception("Failed to create Snowflake session")
            raise
    

    @staticmethod
    def extract_snowflake_objects_from_json(file_path):
        with open(file_path, 'r') as file:
            snowflake_objects = json.load(file)
        logging.info("Loaded Snowflake object definitions from %s", file_path)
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

    @staticmethod
    def _sql_literal(value: str) -> str:
        """Wrap a value as a SQL string literal."""
        return "'" + str(value).replace("'", "''") + "'"

    @staticmethod
    def _quote_identifier(name: str) -> str:
        """Quote a Snowflake identifier (case-sensitive when double-quoted)."""
        return '"' + str(name).replace('"', '""') + '"'

    def _get_column_lookup(self, database: str, schema: str, table: str) -> dict:
        """
        Build case-insensitive map: UPPER(column_name) -> actual column name.

        INFER_SCHEMA / IGNORE_CASE often stores uppercase physical names
        (e.g. PERATIO). Downstream SQL must quote the real name, not a
        hardcoded PascalCase guess.
        """
        rows = self.session.sql(f"""
            SELECT COLUMN_NAME
            FROM {database}.INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = {self._sql_literal(schema)}
              AND TABLE_NAME = {self._sql_literal(table)}
            ORDER BY ORDINAL_POSITION
        """).collect()

        lookup = {row["COLUMN_NAME"].upper(): row["COLUMN_NAME"] for row in rows}
        logging.info(
            "Resolved %d column(s) from %s.%s.%s",
            len(lookup),
            database,
            schema,
            table,
        )
        return lookup

    def _qcol(self, lookup: dict, logical_name: str) -> str:
        """
        Resolve logical_name case-insensitively and return a quoted identifier.
        """
        actual = lookup.get(logical_name.upper())
        if actual is None:
            sample = ", ".join(sorted(lookup.values())[:20])
            raise KeyError(
                f"Column '{logical_name}' not found (case-insensitive). "
                f"Available sample: {sample}..."
            )
        return self._quote_identifier(actual)

    def _ncol(self, lookup: dict, logical_name: str) -> str:
        """
        Resolve column and coerce to DOUBLE safely for arithmetic.

        TRY_CAST(... AS DOUBLE) and TRY_TO_DOUBLE only accept strings;
        both fail at compile time on already-numeric DOUBLE/NUMBER
        (invalid type for parameter 'TO_DOUBLE').

        TO_VARCHAR first normalizes any type to text, then TRY_TO_DOUBLE
        soft-fails dirty tokens ('None', '', 'N/A') and non-numeric
        values to NULL instead of raising.
        """
        return f"TRY_TO_DOUBLE(TO_VARCHAR({self._qcol(lookup, logical_name)}))"

    @staticmethod
    def _upper_alias(name: str) -> str:
        """Return a quoted UPPERCASE column alias for layer tables/views."""
        return '"' + str(name).replace('"', '""').upper() + '"'

# Bronze layer: Creates Snowflake objects and loads raw data into tables
    def bronze_layer_object_creation(self, snowflake_objects):
        # Create database, schema, and stage for raw data storage

        # Durable infra (integration, DB, schemas, stage, pipe): IF NOT EXISTS —
        # CREATE OR REPLACE on STORAGE INTEGRATION rotates the Snowflake IAM user
        # and breaks the AWS trust policy (sts:AssumeRole).
        # Data tables that need type/schema refresh: CREATE OR REPLACE.

        try:

            
            # Convert list to SQL format: ('path1', 'path2', 'path3')
            raw_allowed_locations = os.getenv("S3_ALLOWED_STORAGE_LOCATIONS", "")
            s3_allowed_storage_locations = [
                item.strip() for item in raw_allowed_locations.split(",") if item.strip()
            ]
            if not s3_allowed_storage_locations:
                raise ValueError(
                    "S3_ALLOWED_STORAGE_LOCATIONS is empty or unset. "
                    "Provide at least one S3 path (comma-separated)."
                )
            allowed_locations = "(" + ", ".join(self._sql_literal(p) for p in s3_allowed_storage_locations) + ")"

            logging.info("The available locations are: %s", allowed_locations)

            # Enabled=True means one storage integration can be used for multiple stages
            # Storage integration are account level objects, so they can be used across multiple databases and schemas within the same Snowflake account.
            storage_creation = self.session.sql(f"""
            CREATE STORAGE INTEGRATION IF NOT EXISTS
            {snowflake_objects['BRONZE_LAYER']['STORAGE_INTEGRATION_NAME']}
            TYPE = EXTERNAL_STAGE
            STORAGE_PROVIDER = 'S3'
            ENABLED = TRUE
            STORAGE_AWS_ROLE_ARN = {self._sql_literal(os.getenv('AWS_S3_ARN_ROLE'))}
            STORAGE_ALLOWED_LOCATIONS = {allowed_locations}
            """
            ).collect()

            logging.info("Created storage integration for S3 bucket access.")


            database_creation = self.session.sql(f"""
            CREATE DATABASE IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}
            """).collect()
            logging.info("Created database for raw data storage.")

            schema_creation = self.session.sql(f"""
            CREATE SCHEMA IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}
            """).collect()      
            logging.info("Created schema for raw data storage.")

            file_format_creation  = self.session.sql(
                f"""
                CREATE FILE FORMAT IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}
                TYPE = {snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_TYPE"]}
                """
            ).collect()

            logging.info(f"Created file format for raw {snowflake_objects['BRONZE_LAYER']['FILE_FORMAT_TYPE']} data.")

            # To create an external stage in Snowflake, 
            # we need to specify the S3 bucket URL and the storage integration that we created earlier.
            # The storage integration allows to pull the latest
            # data from the S3 bucket into Snowflake without having to manage AWS credentials directly in the Snowflake session.
            stage_creation = self.session.sql(f"""
                                              
            CREATE STAGE IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}
            URL = {self._sql_literal(os.getenv('S3_BUCKET_URL'))}
            STORAGE_INTEGRATION = {snowflake_objects['BRONZE_LAYER']['STORAGE_INTEGRATION_NAME']}
            FILE_FORMAT = {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}

            """).collect()
            logging.info("Created stage for raw data storage.")

            list_stage_files = self.session.sql(f"""
            LIST @{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}
            """).collect()

            logging.info(f"Total Files in the stage: {len(list_stage_files)}")



            #Creating table structure based on the json file in the stage. 
            # The INFER_SCHEMA function is used to automatically infer the schema of the JSON data in the stage, and the CREATE TABLE statement creates a new table with the inferred schema.
            self.session.sql(f"""
                CREATE OR REPLACE TABLE {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}
                USING TEMPLATE (
                    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
                    FROM TABLE(
                        INFER_SCHEMA(
                            LOCATION => '@{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}',
                            FILE_FORMAT => '{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}',
                            IGNORE_CASE => TRUE
                        )
                    )
                )
            """).collect()

            logging.info("Created table structure based on the JSON file.")


            #Copy raw data from the stage to the table
            self.session.sql(
        f"""
                COPY INTO {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}
                FROM @{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}
                FILE_FORMAT = (FORMAT_NAME = '{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}')
                ON_ERROR = 'CONTINUE'
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                PATTERN = '.*[.]ndjson'
            """).collect()

            logging.info("Copied raw data from the stage to the table.")

            # It doesn't extract existing files from the stage, 
            # but it will automatically ingest new files that are added to the stage after the pipe is created.
            # Create aws event notification for the S3 bucket to trigger the Snowflake pipe when new files are added to the stage.
            self.session.sql(f"""
                CREATE PIPE IF NOT EXISTS {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["PIPE_NAME"]}
                AUTO_INGEST = TRUE
                AS
                COPY INTO {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}
                FROM @{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["STAGE_NAME"]}
                FILE_FORMAT = (FORMAT_NAME = '{snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["FILE_FORMAT_NAME"]}')
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                ON_ERROR = 'CONTINUE'
                PATTERN = '.*[.]ndjson'
            """).collect()

            logging.info("Created pipe for automatic ingestion of new files into the table.")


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
            SELECT DISTINCT "SYMBOL" FROM {snowflake_objects["BRONZE_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["SCHEMA_NAME"]}.{snowflake_objects["BRONZE_LAYER"]["TABLE_NAME"]}
            """).collect()

            logging.info(f"Unique symbols in the table: {[row[0] for row in total_symbols]}")
            logging.info(f"Total unique symbols in the table: {len(total_symbols)}")

        except Exception:
            logging.exception("Bronze layer object creation failed")
            raise
        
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
            logging.info(
                "Retrieved bronze table schema for type conversion (%s columns).",
                len(bronze_schema_df),
            )

            select_exprs = []

            for row in bronze_schema_df:

                col = row["COLUMN_NAME"]
                dtype = row["DATA_TYPE"].upper()
                quoted_col = self._quote_identifier(col)
                alias = self._upper_alias(col)

                # -----------------------------
                # 1. Keep native DATE / TIMESTAMP types; force UPPERCASE alias
                # -----------------------------
                if dtype == "DATE":
                    select_exprs.append(f"{quoted_col} AS {alias}")
                    continue

                if dtype.startswith("TIMESTAMP"):
                    select_exprs.append(f"{quoted_col} AS {alias}")
                    continue

                # -----------------------------
                # 2. TEXT: content-based type inference (name-agnostic)
                #    DOUBLE if values parse as numbers (preferred over DATE)
                #    DATE only when values are date-like but not pure numbers
                #      (TRY_TO_DATE accepts numeric strings as day offsets, so
                #       MarketCapitalization etc. must stay DOUBLE)
                #    else cleaned VARCHAR
                # -----------------------------
                if dtype in ("TEXT", "VARCHAR", "STRING", "CHAR", "CHARACTER"):

                    meaningful = f"""
                        {quoted_col} IS NOT NULL
                        AND TRIM({quoted_col}) <> ''
                        AND UPPER(TRIM({quoted_col})) NOT IN ('NONE', 'NULL', 'N/A', 'NA', '-')
                    """

                    # Profile column once: date vs numeric parse rates on non-null tokens
                    type_profile = self.session.sql(f"""
                        SELECT
                            COUNT_IF(TRY_TO_DATE(TRIM({quoted_col})) IS NOT NULL)
                                / NULLIF(COUNT_IF({meaningful}), 0) AS DATE_RATIO,
                            COUNT_IF(TRY_TO_DOUBLE(TRIM({quoted_col})) IS NOT NULL)
                                / NULLIF(COUNT_IF({meaningful}), 0) AS NUMERIC_RATIO
                        FROM {table_fqn}
                    """).collect()[0]

                    date_ratio = type_profile["DATE_RATIO"]
                    numeric_ratio = type_profile["NUMERIC_RATIO"]

                    # Prefer DOUBLE when values are numeric. Pure numbers
                    # (e.g. MarketCapitalization '294677578000') can also
                    # parse via TRY_TO_DATE as day offsets — do not treat those as DATE.
                    if numeric_ratio and numeric_ratio >= 0.9:
                        select_exprs.append(f"TRY_TO_DOUBLE(TRIM({quoted_col})) AS {alias}")
                    elif date_ratio and date_ratio >= 0.9:
                        select_exprs.append(f"TRY_TO_DATE(TRIM({quoted_col})) AS {alias}")
                    else:
                        # Normalize API null-tokens to SQL NULL; UPPERCASE alias
                        select_exprs.append(
                            f"CASE "
                            f"WHEN NOT ({meaningful}) THEN NULL "
                            f"ELSE {quoted_col} END AS {alias}"
                        )

                    continue

                # -----------------------------
                # 3. fallback — keep value, enforce UPPERCASE alias
                # -----------------------------
                select_exprs.append(f"{quoted_col} AS {alias}")

            silver_db = snowflake_objects["SILVER_LAYER"]["DATABASE_NAME"]
            silver_schema = snowflake_objects["SILVER_LAYER"]["SCHEMA_NAME"]
            silver_table = snowflake_objects["SILVER_LAYER"]["TABLE_NAME"]
            silver_table_fqn = f"{silver_db}.{silver_schema}.{silver_table}"

            # CREATE OR REPLACE so type corrections (e.g. MARKETCAPITALIZATION as DOUBLE)
            # replace any prior incorrect schema instead of leaving stale IF NOT EXISTS tables.
            self.session.sql(f"""
            CREATE OR REPLACE TABLE {silver_table_fqn} AS
            SELECT DISTINCT
                {", ".join(select_exprs)}
            FROM {table_fqn}
            """).collect()

            silver_df = self.session.table(silver_table_fqn)

            logging.info("Created silver layer table with cleaned and transformed data.")
            logging.info("Silver layer object creation completed successfully.")
            logging.info(f"Total rows in the silver layer table: {silver_df.count()}")
            logging.info(f"Total columns in the silver layer table: {len(silver_df.columns)}")

            # Resolve physical column names from cleaned silver table (case-insensitive).
            # Prevents invalid-identifier errors when bronze INFER_SCHEMA stores UPPERCASE names.
            col = self._get_column_lookup(silver_db, silver_schema, silver_table)
            # n() = case-safe column + TRY_CAST AS DOUBLE (string or already-numeric)
            n = lambda name: self._ncol(col, name)
            a = self._upper_alias

            silver_metrics_df = self.session.sql(f"""
            SELECT
                SL_DATA.*,

                -- METRIC 1 : ESTIMATED CURRENT PRICE
                ROUND({n("EPS")} * {n("PERatio")}, 2)
                    AS {a("ESTIMATEDCURRENTPRICE")},

                -- METRIC 2 : GRAHAM NUMBER
                CASE
                    WHEN {n("EPS")} > 0 AND {n("BookValue")} > 0
                    THEN ROUND(SQRT(22.5 * {n("EPS")} * {n("BookValue")}), 2)
                    ELSE NULL
                END
                    AS {a("GRAHAMNUMBER")},

                -- METRIC 3 : MARGIN OF SAFETY (%)
                CASE
                    WHEN {n("EPS")} > 0 AND {n("BookValue")} > 0
                    THEN ROUND(
                            (SQRT(22.5 * {n("EPS")} * {n("BookValue")}) - ({n("EPS")} * {n("PERatio")}))
                            / NULLIF(SQRT(22.5 * {n("EPS")} * {n("BookValue")}), 0) * 100,
                        2)
                    ELSE NULL
                END
                    AS {a("MARGINOFSAFETYPCT")},

                -- METRIC 4 : ANALYST UPSIDE POTENTIAL (%)
                ROUND(
                    ({n("AnalystTargetPrice")} - ({n("EPS")} * {n("PERatio")}))
                    / NULLIF(({n("EPS")} * {n("PERatio")}), 0) * 100,
                2)
                    AS {a("ANALYSTUPSIDEPCT")},

                -- METRIC 5 : ANALYST CONSENSUS SCORE (1–5)
                CASE
                    WHEN ({n("AnalystRatingStrongBuy")} + {n("AnalystRatingBuy")}
                        + {n("AnalystRatingHold")} + {n("AnalystRatingSell")}
                        + {n("AnalystRatingStrongSell")}) = 0
                    THEN NULL
                    ELSE ROUND(
                        (
                            ({n("AnalystRatingStrongBuy")}  * 5)
                            + ({n("AnalystRatingBuy")}        * 4)
                            + ({n("AnalystRatingHold")}       * 3)
                            + ({n("AnalystRatingSell")}       * 2)
                            + ({n("AnalystRatingStrongSell")} * 1)
                        )
                        / NULLIF(
                            {n("AnalystRatingStrongBuy")} + {n("AnalystRatingBuy")}
                            + {n("AnalystRatingHold")}      + {n("AnalystRatingSell")}
                            + {n("AnalystRatingStrongSell")},
                        0),
                    2)
                END
                    AS {a("ANALYSTCONSENSUSSCORE")},

                -- METRIC 6 : ANALYST BUY RATIO (%)
                ROUND(
                    ({n("AnalystRatingStrongBuy")} + {n("AnalystRatingBuy")})
                    / NULLIF(
                        {n("AnalystRatingStrongBuy")} + {n("AnalystRatingBuy")}
                        + {n("AnalystRatingHold")}      + {n("AnalystRatingSell")}
                        + {n("AnalystRatingStrongSell")},
                    0) * 100,
                2)
                    AS {a("ANALYSTBUYRATIOPCT")},

                -- METRIC 7 : 52-WEEK RANGE POSITION (%)
                ROUND(
                    (({n("EPS")} * {n("PERatio")}) - {n("52WeekLow")})
                    / NULLIF({n("52WeekHigh")} - {n("52WeekLow")}, 0) * 100,
                2)
                    AS {a("WEEKRANGEPOSITIONPCT")},

                -- METRIC 8 : DISTANCE FROM 52-WEEK HIGH (%)
                ROUND(
                    (({n("EPS")} * {n("PERatio")}) - {n("52WeekHigh")})
                    / NULLIF({n("52WeekHigh")}, 0) * 100,
                2)
                    AS {a("DISTANCEFROM52WHIGHPCT")},

                -- METRIC 9 : GOLDEN / DEATH CROSS SIGNAL
                CASE
                    WHEN {n("50DayMovingAverage")} >  {n("200DayMovingAverage")} * 1.02
                        THEN 'Golden Cross — Bullish'
                    WHEN {n("50DayMovingAverage")} <  {n("200DayMovingAverage")} * 0.98
                        THEN 'Death Cross — Bearish'
                    ELSE     'Neutral — MAs Converging'
                END
                    AS {a("MACROSSSIGNAL")},

                -- METRIC 10 : PRICE vs 200-DAY MA VARIANCE (%)
                ROUND(
                    (({n("EPS")} * {n("PERatio")}) - {n("200DayMovingAverage")})
                    / NULLIF({n("200DayMovingAverage")}, 0) * 100,
                2)
                    AS {a("PRICEVS200DMAVARIANCEPCT")},

                -- METRIC 11 : EARNINGS YIELD (%)
                ROUND(
                    1.0 / NULLIF({n("PERatio")}, 0) * 100,
                2)
                    AS {a("EARNINGSYIELDPCT")},

                -- METRIC 12 : TRAILING vs FORWARD PE SPREAD
                ROUND({n("PERatio")} - {n("ForwardPE")}, 2)
                    AS {a("PESPREAD_TRAILINGMINUSFORWARD")},

                -- METRIC 13 : DIVIDEND PAYOUT RATIO (%)
                CASE
                    WHEN {n("EPS")} > 0
                    THEN ROUND({n("DividendPerShare")} / {n("EPS")} * 100, 2)
                    ELSE NULL
                END
                    AS {a("DIVIDENDPAYOUTRATIOPCT")},

                -- METRIC 14 : DIVIDEND COVERAGE RATIO
                CASE
                    WHEN {n("DividendPerShare")} > 0
                    THEN ROUND({n("EPS")} / {n("DividendPerShare")}, 2)
                    ELSE NULL
                END
                    AS {a("DIVIDENDCOVERAGERATIO")},

                -- METRIC 15 : GROSS MARGIN (%)
                ROUND(
                    {n("GrossProfitTTM")}
                    / NULLIF({n("RevenueTTM")}, 0) * 100,
                2)
                    AS {a("GROSSMARGINPCT")},

                -- METRIC 16 : EBITDA MARGIN (%)
                ROUND(
                    {n("EBITDA")}
                    / NULLIF({n("RevenueTTM")}, 0) * 100,
                2)
                    AS {a("EBITDAMARGINPCT")},

                -- METRIC 17 : REVENUE PER SHARE (Derived)
                ROUND(
                    {n("RevenueTTM")}
                    / NULLIF({n("SharesOutstanding")}, 0),
                2)
                    AS {a("REVENUEPERSHAREDERIVED")},

                -- METRIC 18 : ENTERPRISE VALUE ESTIMATED
                ROUND(
                    {n("RevenueTTM")} * {n("EVToRevenue")},
                0)
                    AS {a("ENTERPRISEVALUEESTIMATED")},

                -- METRIC 19 : FLOAT RATIO (%)
                ROUND(
                    {n("SharesFloat")}
                    / NULLIF({n("SharesOutstanding")}, 0) * 100,
                2)
                    AS {a("FLOATRATIOPCT")},

                -- METRIC 20 : TOTAL SMART-MONEY OWNERSHIP (%)
                ROUND({n("PercentInsiders")} + {n("PercentInstitutions")}, 3)
                    AS {a("TOTALSMARTMONEYOWNERSHIPPCT")},

                -- METRIC 21 : ROIC PROXY (%)
                ROUND(
                    ({n("ProfitMargin")} * {n("RevenueTTM")})
                    / NULLIF({n("MarketCapitalization")}, 0) * 100,
                2)
                    AS {a("ROICPROXYPCT")},

                -- METRIC 22 : BETA-ADJUSTED EARNINGS GROWTH
                CASE
                    WHEN {n("Beta")} > 0
                    THEN ROUND({n("QuarterlyEarningsGrowthYOY")} / {n("Beta")}, 4)
                    ELSE NULL
                END
                    AS {a("BETAADJUSTEDEARNINGSGROWTH")},

                -- METRIC 23 : QUALITY COMPOSITE SCORE (0–100)
                ROUND(
                    (
                        ({n("ReturnOnEquityTTM")} * 0.30)
                        + ({n("ReturnOnAssetsTTM")} * 0.20)
                        + ({n("GrossProfitTTM")}
                        / NULLIF({n("RevenueTTM")}, 0) * 0.25)
                        + ({n("ProfitMargin")}      * 0.25)
                    ) * 100,
                2)
                    AS {a("QUALITYCOMPOSITESCORE")},

                -- METRIC 24 : VALUATION COMPOSITE MULTIPLE (lower = cheaper)
                ROUND(
                    (
                        COALESCE({n("PERatio")},              0) * 0.30
                        + COALESCE({n("PriceToBookRatio")},     0) * 0.20
                        + COALESCE({n("PriceToSalesRatioTTM")}, 0) * 0.25
                        + COALESCE({n("EVToEBITDA")},           0) * 0.25
                    ),
                2)
                    AS {a("VALUATIONCOMPOSITEMULTIPLE")},

                -- METRIC 25 : MOMENTUM SCORE
                ROUND(
                    (
                        ((({n("EPS")} * {n("PERatio")}) - {n("52WeekLow")})   / NULLIF({n("52WeekLow")},  0) * 100)
                        - (({n("52WeekHigh")}  - ({n("EPS")} * {n("PERatio")})) / NULLIF({n("52WeekHigh")}, 0) * 100)
                    ),
                2)
                    AS {a("MOMENTUMSCORE")},

                -- METRIC 26 : RISK-ADJUSTED DIVIDEND YIELD
                CASE
                    WHEN {n("Beta")} > 0
                    THEN ROUND({n("DividendYield")} / {n("Beta")}, 4)
                    ELSE NULL
                END
                    AS {a("RISKADJUSTEDDIVIDENDYIELD")},

                -- METRIC 27 : GROWTH vs VALUE CLASSIFICATION
                CASE
                    WHEN {n("PEGRatio")} < 1   AND {n("PERatio")} < 20  THEN 'Deep Value'
                    WHEN {n("PEGRatio")} < 1   AND {n("PERatio")} >= 20 THEN 'GARP — Growth at Reasonable Price'
                    WHEN {n("PEGRatio")} BETWEEN 1 AND 2           THEN 'Fairly Valued Growth'
                    WHEN {n("PEGRatio")} > 2   AND {n("PERatio")} < 25  THEN 'Value Trap Risk'
                    WHEN {n("PEGRatio")} > 2   AND {n("PERatio")} >= 25 THEN 'Expensive Growth'
                    ELSE 'Unclassified'
                END
                    AS {a("GROWTHVALUECLASSIFICATION")},

                -- METRIC 28 : BETA RISK CLASSIFICATION
                CASE
                    WHEN {n("Beta")} < 0.5               THEN 'Ultra Defensive'
                    WHEN {n("Beta")} BETWEEN 0.5 AND 0.8 THEN 'Defensive'
                    WHEN {n("Beta")} BETWEEN 0.8 AND 1.2 THEN 'Market Neutral'
                    WHEN {n("Beta")} BETWEEN 1.2 AND 1.6 THEN 'Aggressive'
                    WHEN {n("Beta")} > 1.6               THEN 'High Speculative'
                    ELSE 'Unknown'
                END
                    AS {a("BETARISKCLASSIFICATION")}

            FROM {silver_table_fqn} SL_DATA
               """)

            # The final silver layer table with the added metrics is saved as a new table in the silver layer schema.
            metrics_table_fqn = (
                f"{silver_db}.{silver_schema}.{snowflake_objects['SILVER_LAYER']['TRANSFORMED_TABLE_NAME']}"
            )
            metrics_select_sql = silver_metrics_df.queries["queries"][0]
            self.session.sql(f"""
            CREATE OR REPLACE TABLE {metrics_table_fqn} AS
            {metrics_select_sql}
            """).collect()
            logging.info("Created silver layer table with added metrics.")

            silver_metrics_df_columns_count = len(silver_metrics_df.columns)
            silver_metrics_df_rows_count = silver_metrics_df.count()
            logging.info(f"Total rows in the silver layer table with metrics: {silver_metrics_df_rows_count}")
            logging.info(f"Total columns in the silver layer table with metrics: {silver_metrics_df_columns_count}")


        except Exception:
            logging.exception("Silver layer object creation failed")
            raise
        
        finally:
            logging.info("Silver Layer Executed")

    def gold_layer_object_creation(self, snowflake_objects, config):
        try:
            # This is where we would create the gold layer objects such as aggregated tables, materialized views, or data marts based on the silver layer data.
            # The specific transformations and aggregations would depend on the business requirements and use cases for the stock data.

            gold_schema_creation = self.session.sql(f"""
            CREATE SCHEMA IF NOT EXISTS {snowflake_objects["GOLD_LAYER"]["DATABASE_NAME"]}.{snowflake_objects["GOLD_LAYER"]["SCHEMA_NAME"]}
            """).collect()
            logging.info("Created gold layer schema for business-ready data.")

            # Resolve physical names from silver metrics table so gold adapts to bronze casing.
            src_db = snowflake_objects["SILVER_LAYER"]["DATABASE_NAME"]
            src_schema = snowflake_objects["SILVER_LAYER"]["SCHEMA_NAME"]
            src_table = snowflake_objects["SILVER_LAYER"]["TRANSFORMED_TABLE_NAME"]
            src_fqn = f"{src_db}.{src_schema}.{src_table}"
            col = self._get_column_lookup(src_db, src_schema, src_table)
            c = lambda name: self._qcol(col, name)
            n = lambda name: self._ncol(col, name)
            a = self._upper_alias

            business_ready_table = self.session.sql(f"""
            CREATE OR REPLACE DYNAMIC TABLE {snowflake_objects['GOLD_LAYER']['DATABASE_NAME']}.{snowflake_objects['GOLD_LAYER']['SCHEMA_NAME']}.{snowflake_objects['GOLD_LAYER']['TABLE_NAME']}
            WAREHOUSE = {self.config["SNOWFLAKE_WAREHOUSE"]}    
            TARGET_LAG = '1 DAY'
            AS
            SELECT
            {c("Symbol")} AS {a("SYMBOL")},
            {c("Name")} AS {a("NAME")},
            {c("Sector")} AS {a("SECTOR")},
            {c("Industry")} AS {a("INDUSTRY")},
            CASE
            WHEN {n("MarketCapitalization")} >= 1e12 THEN '$' || ROUND({n("MarketCapitalization")} / 1e12, 2) || 'T'
            WHEN {n("MarketCapitalization")} >= 1e9  THEN '$' || ROUND({n("MarketCapitalization")} / 1e9, 2) || 'B'
            WHEN {n("MarketCapitalization")} >= 1e6  THEN '$' || ROUND({n("MarketCapitalization")} / 1e6, 2) || 'M'
            WHEN {n("MarketCapitalization")} >= 1e3  THEN '$' || ROUND({n("MarketCapitalization")} / 1e3, 2) || 'K'
            ELSE '$' || TO_VARCHAR({n("MarketCapitalization")})
            END AS {a("MARKETCAPITALIZATION")},
            {n("PERatio")} AS {a("PERATIO")},
            {n("ForwardPE")} AS {a("FORWARDPE")},
            {n("PriceToBookRatio")} AS {a("PRICETOBOOKRATIO")},
            {n("PriceToSalesRatioTTM")} AS {a("PRICETOSALESRATIOTTM")},
            {n("PEGRatio")} AS {a("PEGRATIO")},
            {n("MarginOfSafetyPct")} AS {a("MARGINOFSAFETYPERCENTAGE")},
            ROUND({n("ReturnOnEquityTTM")} * 100, 2) AS {a("RETURNONEQUITYTTMPERCENTAGE")},
            ROUND({n("ReturnOnAssetsTTM")} * 100, 2) AS {a("RETURNONASSETSTTMPERCENTAGE")},
            ROUND({n("OperatingMarginTTM")} * 100, 2) AS {a("OPERATINGMARGINTTMPERCENTAGE")},
            {n("GrossMarginPct")} AS {a("GROSSMARGINPERCENTAGE")},
            {n("QualityCompositeScore")} AS {a("QUALITYCOMPOSITESCORE")},
            ROUND({n("QuarterlyRevenueGrowthYOY")} * 100, 2) AS {a("QUARTERLYREVENUEGROWTHYOYPERCENTAGE")},
            ROUND({n("QuarterlyEarningsGrowthYOY")} * 100, 2) AS {a("QUARTERLYEARNINGSGROWTHYOYPERCENTAGE")},
            CASE
            WHEN {n("RevenueTTM")} >= 1e12 THEN '$' || ROUND({n("RevenueTTM")} / 1e12, 2) || 'T'
            WHEN {n("RevenueTTM")} >= 1e9  THEN '$' || ROUND({n("RevenueTTM")} / 1e9, 2) || 'B'
            WHEN {n("RevenueTTM")} >= 1e6  THEN '$' || ROUND({n("RevenueTTM")} / 1e6, 2) || 'M'
            WHEN {n("RevenueTTM")} >= 1e3  THEN '$' || ROUND({n("RevenueTTM")} / 1e3, 2) || 'K'
            ELSE '$' || TO_VARCHAR({n("RevenueTTM")})
            END AS {a("REVENUETTM")},
            {n("MomentumScore")} AS {a("MOMENTUMSCORE")},
            {c("MACrossSignal")} AS {a("MACROSSSIGNAL")},
            {n("PriceVs200DMAVariancePct")} AS {a("PRICEVS200DMAVARIANCEPERCENTAGE")},
            {n("DistanceFrom52WHighPct")} AS {a("DISTANCEFROM52WHIGHPERCENTAGE")},
            ROUND({n("DividendYield")} * 100, 2) AS {a("DIVIDENDYIELDPERCENTAGE")},
            {n("DividendCoverageRatio")} AS {a("DIVIDENDCOVERAGERATIO")},
            {n("DividendPayoutRatioPct")} AS {a("DIVIDENDPAYOUTRATIOPERCENTAGE")},
            {n("Beta")} AS {a("BETA")},
            {c("BetaRiskClassification")} AS {a("BETARISKCLASSIFICATION")},
            {n("AnalystConsensusScore")} AS {a("ANALYSTCONSENSUSSCORE")},
            {n("AnalystBuyRatioPct")} AS {a("ANALYSTBUYRATIOPERCENTAGE")},
            {n("AnalystUpsidePct")} AS {a("ANALYSTUPSIDEPERCENTAGE")},
            {n("AnalystTargetPrice")} AS {a("ANALYSTTARGETPRICE$")},
            {c("GrowthValueClassification")} AS {a("GROWTHVALUECLASSIFICATION")}

            FROM {src_fqn}
            """).collect()
            logging.info(
                "Created gold layer dynamic table %s.%s.%s.",
                snowflake_objects["GOLD_LAYER"]["DATABASE_NAME"],
                snowflake_objects["GOLD_LAYER"]["SCHEMA_NAME"],
                snowflake_objects["GOLD_LAYER"]["TABLE_NAME"],
            )

            logging.info("Gold layer object creation completed successfully.")
        
        except Exception:
            logging.exception("Gold layer object creation failed")
            raise
        
        finally:
            logging.info("Gold Layer Executed")


    def export_unique_gold_layer_tickers(self, snowflake_objects):
        gold_db = snowflake_objects["GOLD_LAYER"]["DATABASE_NAME"]
        gold_schema = snowflake_objects["GOLD_LAYER"]["SCHEMA_NAME"]
        gold_table = snowflake_objects["GOLD_LAYER"]["TABLE_NAME"]

        try:
            # collect() + stdlib csv — no to_pandas() / pyarrow bridge required.
            gold_col = self._get_column_lookup(gold_db, gold_schema, gold_table)
            gold_symbol = self._qcol(gold_col, "Symbol")

            rows = self.session.sql(f"""
                SELECT DISTINCT {gold_symbol} AS "SYMBOL"
                FROM {gold_db}.{gold_schema}.{gold_table}
                WHERE {gold_symbol} IS NOT NULL
                ORDER BY 1
            """).collect()

            tickers = [row["SYMBOL"] for row in rows if row["SYMBOL"]]

            csv_path = resolve_file_path(
                os.getenv("AI_TICKERS_CSV_PATH", "ai_tickers.csv")
            )
            csv_path.parent.mkdir(parents=True, exist_ok=True)

            with open(csv_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(["SYMBOL"])
                writer.writerows([[t] for t in tickers])

            logging.info(
                "Exported %s unique stock ticker(s) to CSV: %s",
                len(tickers),
                csv_path,
            )
        
        except Exception:
            logging.exception("Exporting unique stock tickers to CSV failed")
            raise
        
        finally:
            logging.info("Export Unique Stock Tickers Executed")

    
    def add_ai_stock_summaries(self, snowflake_objects):
        try:

            schema = self.session.sql(f"""
            CREATE SCHEMA IF NOT EXISTS 
            {snowflake_objects['AI_LAYER']['DATABASE_NAME']}.{snowflake_objects['AI_LAYER']['SCHEMA_NAME']}
            """).collect()

            logging.info("Created AI layer schema for storing AI-generated stock summaries.")
            
            # main() function retuns a list of dictionaries with the stock summaries generated by the AI model for each ticker.
            
            logging.info("Generating AI stock summaries.")
            ai_db = snowflake_objects["AI_LAYER"]["DATABASE_NAME"]
            ai_schema = snowflake_objects["AI_LAYER"]["SCHEMA_NAME"]
            ai_table = snowflake_objects["AI_LAYER"]["TABLE_NAME"]
            ai_table_fqn = f"{ai_db}.{ai_schema}.{ai_table}"

            # Write with UPPERCASE aliases so AI layer columns match silver/gold convention

            ai_rows = main() or []
            if not ai_rows:
                raise ValueError("AI stock summary generation returned no rows")

            a = self._upper_alias

            ai_df = self.session.create_dataframe(
                [
                    (
                        row.get("ticker_symbol"),
                        row.get("llm_response"),
                        row.get("model_used"),
                    )
                    for row in ai_rows
                ],
                schema=["TICKER_SYMBOL", "LLM_RESPONSE", "MODEL_USED"],
            )
            ai_df.write.mode("overwrite").save_as_table(ai_table_fqn)

            logging.info(
                "Saved AI stock summaries to %s (%s rows).",
                ai_table_fqn,
                len(ai_rows),
            )
            
            gold_db = snowflake_objects["GOLD_LAYER"]["DATABASE_NAME"]
            gold_schema = snowflake_objects["GOLD_LAYER"]["SCHEMA_NAME"]
            gold_table = snowflake_objects["GOLD_LAYER"]["TABLE_NAME"]
            gold_col = self._get_column_lookup(gold_db, gold_schema, gold_table)
            gold_symbol = self._qcol(gold_col, "Symbol")



            ai_col = self._get_column_lookup(ai_db, ai_schema, ai_table)
            ai_ticker = self._qcol(ai_col, "TICKER_SYMBOL")
            ai_response = self._qcol(ai_col, "LLM_RESPONSE")
            ai_model = self._qcol(ai_col, "MODEL_USED")

            self.session.sql(f"""
            CREATE OR REPLACE VIEW {gold_db}.{gold_schema}.{snowflake_objects['GOLD_LAYER']['VIEW_NAME']} AS
            SELECT
            GOLD_LAYER.*,
            AI_LAYER.{ai_response} AS {a("AISTOCKSUMMARY")},
            AI_LAYER.{ai_model} AS {a("LLMMODELUSED")}
            FROM {gold_db}.{gold_schema}.{gold_table} GOLD_LAYER
            LEFT JOIN {ai_db}.{ai_schema}.{ai_table} AI_LAYER
            ON GOLD_LAYER.{gold_symbol} = AI_LAYER.{ai_ticker}
            """).collect()
            logging.info(
                "Created gold layer view %s with AI summaries joined.",
                snowflake_objects["GOLD_LAYER"]["VIEW_NAME"],
            )
            
            logging.info("AI-generated stock summaries have been added to the gold layer.")
        
        except Exception:
            logging.exception("AI stock summary addition failed")
            raise
        
        finally:
            logging.info("AI Stock Summary Addition Executed")



