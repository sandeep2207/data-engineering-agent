# data-engineering-agent

A Claude API-powered agent that generates production-ready Apache Flink and PySpark pipelines from natural language descriptions. Uses a tool-use loop: schema introspection → code generation → dry-run validation → output.

Inspired by the internal AI developer tooling built at FairMoney that reduced feature engineering cycle time by ~50%.

```
User prompt → Claude Agent → Tool: inspect_schema
                           → Tool: generate_pipeline
                           → Tool: validate_syntax
                           → Tool: dry_run
                           → Production-ready code + architecture doc
```

## Demo

```bash
$ python src/agent/agent.py \
  --prompt "Create a Flink job that reads card transactions from Kafka,
             computes a 60-second velocity window per card_id,
             and flags cards with more than 10 transactions as fraud"

[Agent] Inspecting schema for topic: transactions...
[Agent] Generating Flink pipeline...
[Agent] Validating syntax...
[Agent] Running dry-run validation...
[Agent] Writing output to: output/velocity_fraud_detector.py

Done! Generated:
  output/velocity_fraud_detector.py     (Flink job)
  output/velocity_fraud_detector.md     (architecture doc)
  output/velocity_fraud_detector_test.py (unit tests)
```

## Quick start

```bash
git clone https://github.com/sandeep2207/data-engineering-agent
cd data-engineering-agent
pip install -r requirements.txt

export ANTHROPIC_API_KEY=your_key_here

# Generate a Flink job
python src/agent/agent.py --prompt "Read from Kafka topic orders, join with customers topic on customer_id, write enriched stream to BigQuery"

# Generate a PySpark pipeline
python src/agent/agent.py --type pyspark --prompt "Read parquet files from S3, compute daily revenue by merchant, write back to S3 partitioned by date"

# Interactive mode
python src/agent/agent.py --interactive
```

## How it works

The agent uses Claude's tool use (function calling) in a loop:

### Tools available to the agent

| Tool | Description |
|---|---|
| `inspect_schema` | Introspects Kafka topic schema or Parquet file structure |
| `generate_pipeline` | Generates Flink or PySpark code from spec |
| `validate_syntax` | Runs AST validation on generated Python code |
| `dry_run` | Executes the pipeline in dry-run mode against sample data |
| `write_output` | Saves generated files to the output directory |
| `search_docs` | RAG search over Flink/Spark documentation |

### Agent loop

```
1. Parse user prompt → extract: source, transforms, sink, type (Flink/Spark)
2. inspect_schema → understand the actual data structure
3. search_docs → retrieve relevant API docs for the transforms needed
4. generate_pipeline → produce code with correct API calls
5. validate_syntax → AST check, catch obvious errors
6. dry_run → run against 100 sample records, verify output schema
7. write_output → save code + architecture doc + unit tests
```

## Project structure

```
data-engineering-agent/
├── src/
│   ├── agent/
│   │   ├── agent.py              # Main agent loop (Claude tool use)
│   │   └── cli.py                # CLI interface
│   ├── tools/
│   │   ├── schema_inspector.py   # Kafka / Parquet schema introspection
│   │   ├── code_generator.py     # Pipeline code generation
│   │   ├── validator.py          # AST syntax validation
│   │   ├── dry_runner.py         # Dry-run execution
│   │   └── doc_search.py         # RAG over Flink/Spark docs
│   └── prompts/
│       ├── system_prompt.py      # Agent system prompt
│       ├── flink_prompt.py       # Flink-specific prompt templates
│       └── spark_prompt.py       # PySpark-specific prompt templates
├── config/
│   └── tools.yaml                # Tool definitions for Claude API
├── docs/
│   └── architecture.md           # Design decisions
├── examples/
│   ├── fraud_velocity.md         # Example: fraud velocity detector
│   ├── etl_enrichment.md         # Example: stream enrichment
│   └── feature_pipeline.md       # Example: ML feature pipeline
├── output/                       # Generated pipelines land here
├── requirements.txt
└── README.md
```

## Example outputs

### Input
```
"Read transactions from Kafka, compute 1-hour rolling average amount per card,
 flag cards where current transaction > 3x the average, sink alerts to Postgres"
```

### Output — generated Flink job (excerpt)
```python
class AmountDeviationDetector(ProcessWindowFunction):
    def process(self, key, context, elements):
        txns = list(elements)
        amounts = [t["amount"] for t in txns]
        avg = sum(amounts) / len(amounts)
        latest = txns[-1]
        if latest["amount"] > 3 * avg:
            yield { "card_id": key, "amount": latest["amount"],
                    "avg": avg, "ratio": latest["amount"] / avg }
```

## Configuration

Set your Anthropic API key:
```bash
export ANTHROPIC_API_KEY=sk-ant-...
```

Optional config in `config/tools.yaml`:
```yaml
model: claude-sonnet-4-6
max_tokens: 4096
pipeline_type: flink      # flink | pyspark
output_dir: output/
dry_run_sample_size: 100
```

## Related projects

- [real-time-fraud-detection](https://github.com/sandeep2207/real-time-fraud-detection) — a pipeline this agent can generate
- [ml-feature-store-platform](https://github.com/sandeep2207/ml-feature-store-platform) — feature pipelines this agent can scaffold

## Author

**Sandeep Singh Rawat** — Data Engineering Manager at FairMoney
[LinkedIn](https://linkedin.com/in/sandeepsingh-rawat-17a52ab1) · [GitHub](https://github.com/sandeep2207)
