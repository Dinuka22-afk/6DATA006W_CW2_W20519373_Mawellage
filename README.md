# GlobalMart Omnichannel Intelligence Platform

Module: 6DATA006W.1 Big Data Analytics, Coursework 2

Student: Dinuka Ruvinda Mawellage  
University of Westminster ID: W20519373  
Terminal digit (D0): 3  
Track: ODD, Consumer Electronics Sales & Purchase Intention

## Dataset and provenance

Publisher: rabieelkharoua  
Source: https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset

The original dataset has not yet been downloaded for this repository. Native file names, exact record counts, version, licence and access date are recorded by `phase1_lakehouse/prepare.py` in `data/derived/manifest.json` after the source is obtained and checked against the publisher listing. The original files remain unchanged under `data/raw/`. The manifest includes the native headers and SHA-256 file hashes.

| Standard field | Source and transformation |
|---|---|
| record_id | SHA-256 of source file name and logical CSV row number |
| product_id | Trimmed ProductID |
| category | Trimmed ProductCategory |
| primary_metric | Numeric ProductPrice, in published currency units |
| secondary_metric | Numeric CustomerSatisfaction, scale 1 to 5 |
| target_label | Native PurchaseIntent (0 or 1) |
| event_timestamp | Deterministic synthetic UTC time in January 2024, seed 42 |
| summary_context | Factual derived text from brand, category, price and satisfaction |
| scd_value | ProductPrice |

Bronze preserves all native raw values and source metadata. Silver rejects invalid product IDs, categories, prices, satisfaction and labels. The stable record key retains legitimate repeated observations, rather than dropping every duplicate product ID. The SCD baseline selects the first valid record per product in sorted source-file and row order. The deterministic synthetic change batch selects up to 500 product IDs in sorted order, increasing price by 5% plus 0.01 before rounding to two decimal places. Historical validity dates are synthetic.

The streaming event source is simulated, not an observed clickstream. Seed 42 selects shopping event types and latency. The current UTC replay start and event sequence define emission timestamps. Positive PurchaseIntent identifies intent, not proof of a sale.

## Architecture

Kaggle CSV > Bronze Delta > Silver Delta > Gold Delta + SCD dimension  
Silver > simulated events > Event Hubs > ASA > ADLS JSON > Blob-trigger Function  
Silver > Cosmos DB > Streamlit; Silver > ADX; Gold Parquet > Streamlit fallback  
Original CSV > AutoML; Silver > evidence-grounded LLM > Content Safety

## Setup

Python 3.11 and Java 17 are recommended. Install `requirements.txt` into a virtual environment. Run modules from the repository root. Download the assigned dataset with the Kaggle CLI and preserve it in `data/raw/`. Cloud service configuration values are provided through environment variables, never committed.

Main entry points:

- `python -m phase1_lakehouse.prepare`
- `python -m phase1_lakehouse.pipeline`
- `python -m phase2_streaming.producer`
- `python -m phase3_serving.cosmos_load`
- `python -m phase3_serving.adx_export`
- `python -m streamlit run phase3_serving/app.py`
- `python -m phase4_mlops.prepare_ml`
- `python -m phase4_mlops.submit_automl`
- `python -m phase4_mlops.llm_inference`
- `python -m phase4_mlops.safety`
- `python -m unittest discover -s tests -v`

The separate execution guide specifies the parameters, Azure resources and evidence collection procedure.

## Verification status

The repository contains implementation source and automated contract tests. No cloud deployment, source dataset ingestion, RU measurement, AutoML result or live dashboard result is represented as completed. The demonstration video is not yet recorded.
