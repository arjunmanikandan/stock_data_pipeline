# Stock Data Pipeline

**Production-style end-to-end data pipeline** built on Snowflake using the medallion architecture (Bronze → Silver → Gold).

This project demonstrates a complete data engineering workflow — from data ingestion to cleaned analytical tables and AI-enriched insights.

---

### Overview

The pipeline performs the following steps:

1. Fetches stock fundamental data from external APIs
2. Lands raw data in Amazon S3 and loads it into Snowflake **Bronze** layer (with schema inference and Snowpipe-ready design)
3. Cleans, type-casts, and enriches data in the **Silver** layer by calculating 28+ financial metrics
4. Creates a business-ready **Gold** layer using Dynamic Tables
5. Generates AI-powered equity research summaries and joins them with the Gold layer via a view

---

### Architecture


<img width="1168" height="784" alt="F39uq" src="https://github.com/user-attachments/assets/5825291b-2c65-4cb4-9754-b61db91cccf8" />




### Key Features

- Medallion architecture (Bronze → Silver → Gold)
- Automated data loading patterns using Snowflake Stages & schema inference
- 28+ derived financial metrics (Graham Number, Margin of Safety, etc.)
- Dynamic Tables in the Gold layer
- AI-generated equity research summaries
- Configurable via environment variables
- Idempotent object creation

---

### Tech Stack

| Category              | Technology                          |
|-----------------------|-------------------------------------|
| Language              | Python                              |
| Data Warehouse        | Snowflake + Snowpark                |
| Ingestion             | Alpha Vantage API, Amazon S3        |
| Transformation        | Snowpark, Pandas                    |
| AI Enrichment         | LLM-based equity summaries          |
| Configuration         | python-dotenv                       |


---
