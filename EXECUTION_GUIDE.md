# GlobalMart Execution Guide

## Environment setup

Recommended: Python 3.11 and Java 17.

For a fresh installation:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Run all commands from the repository root.
Do not commit credentials, connection strings or API keys.

## Phase 1 - Lakehouse

Download the allocated Kaggle dataset:

```powershell
kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw
```

Prepare the original dataset:

```powershell
python -m phase1_lakehouse.prepare --version 1 --licence "CC BY 4.0" --accessed 2026-12-23
```

The metadata above describes the original coursework download.
For a new dataset download, verify the version, licence and access date.

For local Spark execution, leave ADLS_ACCOUNT unset.

```powershell
$env:SPARK_MASTER = "local[2]"
python -m phase1_lakehouse.pipeline --run-id local02
```

For Azure storage execution, configure ADLS_ACCOUNT and ADLS_KEY
using authorised environment variables. Provision the bronze, silver
and gold containers beforehand.

```powershell
python -m phase1_lakehouse.pipeline --run-id cloud02
```

Use a new run ID for repeat executions. Preserve original evidence.

## Phase 2 - Streaming

Required environment variables:

- EVENTHUB_CONNECTION_STRING
- EVENTHUB_NAME

Provision Event Hubs with 1 throughput unit and 2 partitions.
Configure Stream Analytics with Event Hub input, 1 streaming unit,
and an ADLS streaming-sink output.

Use phase2_streaming/window.sql for the 10-second tumbling window.
Deploy the Blob-triggered Function from phase2_streaming/function_app.

Execute the simulated producer:

```powershell
python -m phase2_streaming.producer --rate 10 --count 300
```

Verify incoming events, aggregate JSON files and Function App logs.
Stop the streaming job after collecting evidence.

## Phase 3 - Operational serving

Cosmos DB configuration:

- COSMOS_ENDPOINT
- COSMOS_KEY
- COSMOS_DATABASE (default: globalmart)
- COSMOS_CONTAINER (default: products)

Use a serverless Cosmos DB for NoSQL account and partition by /product_id.

```powershell
python -m phase3_serving.cosmos_load
```

The loader uses the derived Silver CSV and records RU measurements.

For Azure Data Explorer, create the Electronics table using
adx_schema.kql and ingest the exported cleaned records:

```powershell
python -m phase3_serving.adx_export
```

Execute the three KQL scripts in the selected ADX database:

- 01_percentile.kql
- 02_term_search.kql
- 03_time_series.kql

Run the local dashboard:

```powershell
python -m streamlit run phase3_serving/app.py
```

Open http://localhost:8501.

Gold Parquet is the supported alternative when Cosmos DB
credentials are not configured.

## Phase 4 - MLOps and Generative AI

Prepare the machine learning dataset:

```powershell
python -m phase4_mlops.prepare_ml
```

Required Azure ML configuration:

- AZURE_SUBSCRIPTION_ID
- AZURE_RESOURCE_GROUP
- AZURE_ML_WORKSPACE
- AZURE_ML_COMPUTE

Use Azure CLI authentication and an authorised CPU compute cluster
with a minimum instance count of zero.

```powershell
az login
python -m phase4_mlops.submit_automl
```

Training is capped at 15 minutes. Inspect the champion model,
validation and test metrics, confusion matrices and feature importance.

Configure LLM inference using:

- LLM_BASE_URL
- LLM_API_KEY
- LLM_MODEL
- CONTENT_SAFETY_ENDPOINT
- CONTENT_SAFETY_KEY

Execute the grounded inference and safety tests:

```powershell
python -m phase4_mlops.llm_inference --allow-peers
python -m phase4_mlops.safety
```

The peer option is necessary for this dataset because each product
has only one observation. All peers are explicitly labelled.

## Automated verification

```powershell
python -m ruff check --select E9,F63,F7,F82 .
python -m unittest discover -s tests -v
python -m compileall -q phase1_lakehouse phase2_streaming phase3_serving phase4_mlops
```

GitHub Actions executes the automated verification workflow on
push and pull requests.

## Cost management and evidence

Do not repeat completed cloud experiments unnecessarily.
Capture genuine execution evidence before stopping or deleting resources.
Keep the required data, model results and original logs.
Never publish credentials or sensitive configuration values.
