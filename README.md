# Self-Healing AI Data Pipeline

### Apache Airflow · Data Quality Repair · Ollama · Customer Sentiment Analytics

An **on-demand batch pipeline** that validates and repairs Yelp review text, enriches each review with a locally hosted LLM sentiment label, and produces run-level quality metrics. Built with Apache Airflow and Ollama.

> Designed to demonstrate practical data engineering patterns: task orchestration, configurable ingestion, record-level quality checks, resilient inference, and auditable JSON output.

## Why this project

Customer feedback data can be incomplete, inconsistent, or unusable for downstream analysis. This project creates a repeatable workflow that prepares each review, records the repair made, analyzes sentiment, and summarizes the condition of the batch.

### Key capabilities

- **Orchestrated workflow:** Airflow TaskFlow DAG with independently observable processing stages.
- **Configurable batch ingestion:** select a JSON Lines input file, batch size, starting offset, and Ollama model at trigger time.
- **Self-healing text quality:** detects missing, blank, non-string, symbol-only, and overlength review text and applies a recorded repair.
- **LLM enrichment:** classifies reviews as `POSITIVE`, `NEGATIVE`, or `NEUTRAL`, with a confidence score, using Ollama.
- **Graceful degradation:** if Ollama is unavailable, the batch can still complete with clearly marked degraded results instead of failing model setup repeatedly.
- **Auditable output:** writes per-review predictions and repair metadata alongside aggregate rates and sentiment metrics.

## Workflow

```mermaid
flowchart LR
    A[JSON Lines reviews] --> B[Load selected batch]
    B --> C[Diagnose and repair text]
    M[Check Ollama model] --> D[Analyze sentiment]
    C --> D
    D --> E[Aggregate metrics]
    E --> F[Timestamped JSON summary]
    E --> G[Pipeline health report]
```

The DAG is named `self_healing_pipeline` and runs manually; it is not a continuous streaming service.

## Data quality rules

| Condition | Repair | Result status |
| --- | --- | --- |
| Missing or blank text | Replace with `No review text provided.` | Healed |
| Text value is not a string | Convert to text | Healed |
| Text contains no letters or digits | Replace with `[Non-text content]` | Healed |
| Text exceeds the configured length | Truncate and append an ellipsis | Healed |
| Text passes validation | Trim surrounding whitespace | Success |

Malformed JSON Lines are logged and skipped. Original text, detected issue, and repair action are retained in the result where applicable.

## Architecture

1. **Load model** checks the selected Ollama model, attempts to pull it if it is missing, and validates it with a chat request.
2. **Load reviews** reads a configurable slice of JSON Lines records.
3. **Diagnose and heal** applies the text quality rules to each review.
4. **Analyze sentiment** requests a sentiment label and confidence score for each repaired review. Per-review inference attempts are retried.
5. **Aggregate results** writes a timestamped JSON summary with batch, quality, and sentiment metrics.
6. **Generate health report** classifies the run as `HEALTHY`, `WARNING`, `DEGRADED`, or `CRITICAL` and records the report in the Airflow task output.

## Tech stack

- Python
- Apache Airflow 3 (TaskFlow API)
- Ollama local model runtime
- Yelp review dataset in JSON Lines format
- SQLite for local Airflow development

## Run locally

Airflow is supported on Linux; on Windows, run it in WSL2. The commands below assume you are in the repository root inside WSL.

### 1. Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Start Ollama

Install and start Ollama, then make the model available:

```bash
ollama pull llama3.2
```

If Ollama runs on Windows and Airflow runs in WSL2, configure the Windows Ollama server to accept connections from WSL, and limit Windows Firewall access to the WSL network. Ollama listens on localhost by default; see the [Ollama network configuration](https://github.com/ollama/ollama/blob/main/docs/faq.mdx#how-can-i-expose-ollama-on-my-network). In WSL, derive the Windows host gateway and verify the API before starting Airflow:

```bash
OLLAMA_WINDOWS_HOST=$(ip route show default | awk 'NR == 1 {print $3}')
curl "http://$OLLAMA_WINDOWS_HOST:11434/api/tags"
```

### 3. Configure the pipeline and Airflow

```bash
export PIPELINE_BASE_DIR="$PWD"
export PIPELINE_INPUT_FILE="$PWD/input/yelp_academic_dataset_review.json"
export PIPELINE_OUTPUT_DIR="$PWD/output"
export OLLAMA_HOST="http://$OLLAMA_WINDOWS_HOST:11434"
export OLLAMA_MODEL="llama3.2"

export AIRFLOW_HOME="$HOME/airflow-selfhealing"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
airflow db migrate
airflow standalone
```

Keep the terminal open. Open the local Airflow UI at `http://localhost:8080`, find `self_healing_pipeline`, enable it if needed, and trigger a run. Use the UI form to change the batch parameters. Airflow prints the local login details when it starts.

`PIPELINE_BASE_DIR` is required because the DAG has a machine-specific fallback path. The checked-in `airflow.cfg` also contains machine-specific paths; the environment settings above point this run to the current repository and a separate WSL Airflow home.

## DAG parameters

| Parameter | Default | Description |
| --- | --- | --- |
| `input_file` | `PIPELINE_INPUT_FILE` | JSON Lines source file. |
| `batch_size` | `100` | Maximum records to process in a run. |
| `offset` | `0` | Zero-based starting line for the batch. |
| `ollama_model` | `OLLAMA_MODEL` (`llama3.2`) | Model used for sentiment classification. |

## Output

Each run writes a file similar to:

```text
output/sentiment_analysis_summary_2026-12-17_21-41-34_Offset0.json
```

The summary contains run settings, processed/success/healed/degraded totals, success and repair rates, sentiment distribution, repair-action counts, sentiment by star rating, average confidence, and per-review results.

## Observed run analysis

The following comparison comes from two 100-review runs included in this repository's generated output. The first run could not connect to Ollama from WSL; the later run completed sentiment inference.

| Metric | Before Ollama connectivity was fixed | After Ollama connectivity was fixed |
| --- | ---: | ---: |
| Reviews processed | 100 | 100 |
| Successful, unrepaired reviews | 0 | 93 |
| Reviews healed | 0 | 7 |
| Degraded results | 100 | 0 |
| Degradation rate | 100% | 0% |

### What the later run shows

- All **100 reviews** completed without degraded results.
- **93 reviews** passed text checks without repair; **7 reviews** were repaired and retained in the output with healing metadata.
- Sentiment distribution was **80 positive**, **12 negative**, and **8 neutral**. This describes this selected batch only; it should not be generalized to the full Yelp dataset.
- A representative successful record was classified as positive with a model-reported confidence of `0.95`:

```json
{
  "predicted_sentiment": "POSITIVE",
  "confidence": 0.95,
  "status": "success",
  "healing_applied": false
}
```

The comparison demonstrates recovery from an infrastructure connectivity failure and successful batch processing after Ollama became reachable. The confidence value is the model's output, not an independently measured accuracy score; this project run does not include ground-truth sentiment labels for model evaluation.

| Result status | Meaning |
| --- | --- |
| `success` | Text passed quality checks and sentiment inference completed. |
| `healed` | Text was repaired and sentiment inference completed. |
| `degraded` | Ollama model setup was unavailable; a neutral fallback is recorded. |

The health report is written to the Airflow task output. It uses the DAG's thresholds: more than 10% degraded results is `CRITICAL`; any degraded results is `DEGRADED`; otherwise, more than half the batch healed is `WARNING`; all other runs are `HEALTHY`.

## Configuration

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PIPELINE_BASE_DIR` | Developer-specific path in the DAG | Base path for default input and output files. Set this for your environment. |
| `PIPELINE_INPUT_FILE` | `$PIPELINE_BASE_DIR/input/yelp_academic_dataset_review.json` | Input JSON Lines file. |
| `PIPELINE_OUTPUT_DIR` | `$PIPELINE_BASE_DIR/output` | Directory for generated summaries. |
| `PIPELINE_MAX_TEXT_LENGTH` | `2000` | Maximum accepted review text length before truncation. |
| `OLLAMA_HOST` | `http://localhost:11434` | Ollama API address reachable from the Airflow task environment. |
| `OLLAMA_MODEL` | `llama3.2` | Default Ollama model. |
| `OLLAMA_RETRIES` | `3` | Attempts for each sentiment request. |

## Engineering notes and scope

- This is a local development project, not a production deployment. Airflow uses SQLite and XCom to pass batch data, which is suitable for modest batches.
- Processing is manually triggered and batch-oriented; streaming ingestion is outside the current implementation.
- Repairs are recorded in the output but records are not written to a separate quarantine store.
- If an individual inference request fails after the model passes startup validation, the code records a neutral fallback; it does not currently change that review's `success` or `healed` status.
- `OLLAMA_TIMEOUT` is declared in the DAG configuration but is not currently passed into Ollama requests.
- `transformers`, `torch`, and `psycopg2-binary` are listed in `requirements.txt` but are not used by the current DAG.

## Data and licensing

The repository includes Yelp review data. Check the dataset's source terms before redistributing the data or generated results. No project license is currently included.
