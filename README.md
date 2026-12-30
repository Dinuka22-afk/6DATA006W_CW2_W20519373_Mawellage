# GlobalMart Omnichannel Intelligence Platform

Module: 6DATA006W.1 Big Data Analytics, Coursework 2

Student: Dinuka Ruvinda Mawellage  
University of Westminster ID: W20519373  
Terminal digit (D0): 3  
Track: ODD, Consumer Electronics Sales & Purchase Intention

## Dataset and provenance

Publisher: rabieelkharoua  
Source: https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset

The dataset was downloaded and accessed on 23 December 2026.

- Native file: consumer_electronics_sales_data.csv
- Original records: 9,000
- Dataset version: 1
- Licence: CC BY 4.0
- Native columns: ProductID, ProductCategory, ProductBrand, ProductPrice, CustomerAge, CustomerGender, PurchaseFrequency, CustomerSatisfaction, PurchaseIntent.
- Source provenance and SHA-256 checksum are recorded in data/derived/manifest.json.
- Original files are retained locally under data/raw/ and excluded from Git.

Reproducible download:

    kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw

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
- `python -m phase4_mlops.llm_inference --allow-peers`
- `python -m phase4_mlops.safety`
- `python -m unittest discover -s tests -v`

See [EXECUTION_GUIDE.md](EXECUTION_GUIDE.md) for reproducible execution commands, configuration requirements and evidence collection.

## Verification status

- Phase 1: 9,000 Bronze, Silver and Gold records; zero rejected records; 500 synthetic SCD Type 2 changes verified.
- Phase 2: 300 simulated events sent successfully, zero failed sends, and 39 Stream Analytics aggregate output events. Blob-triggered Function execution and alert logs verified.
- Phase 3: 1,000 successful Cosmos DB upserts and three-way RU benchmarks verified. ADX contains 9,000 records, all three KQL queries executed successfully, and the Streamlit dashboard was verified with Gold Parquet.
- Phase 4: AutoML classification completed with LightGBM as the champion model. Validation weighted AUC was approximately 0.95306. Structured GPT-4.1-mini inference and eight Content Safety tests were executed.
- CI: GitHub Actions workflow passed.
- Evidence: Original screenshots and execution logs are retained separately for the technical report.

## Demonstration video

Pending recording. The final 2-3 minute demonstration link will be added before submission.

## Known limitations

- Event timestamps, shopping events and price-change history are synthetic.
- The LLM sample contains one selected-product record and nine labelled category peers because product identifiers are unique in the source dataset.
- Content Safety blocked three of four adversarial tests and allowed all four benign tests.
- Cosmos DB contains a subset of 1,000 upserted records, while ADX and Gold contain all 9,000 records.
- Azure resources are managed to minimise unnecessary cloud costs.


