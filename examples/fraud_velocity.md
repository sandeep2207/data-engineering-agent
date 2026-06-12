# Example: Fraud Velocity Detector

## Input prompt

```
Create a Flink job that reads card transactions from Kafka topic 'transactions',
computes a 60-second sliding window velocity per card_id,
and flags cards with more than 10 transactions as fraud alerts,
sinking results to a 'fraud-alerts' Kafka topic.
```

## Run

```bash
python src/agent/agent.py \
  --type flink \
  --prompt "Create a Flink job that reads card transactions from Kafka topic 'transactions', computes a 60-second sliding window velocity per card_id, and flags cards with more than 10 transactions as fraud alerts, sinking results to a 'fraud-alerts' Kafka topic."
```

## Agent trace

```
[Agent] Starting pipeline generation...
[Agent] Type: flink
[Agent] Prompt: Create a Flink job that reads card transactions...

  [Tool] inspect_schema(source_type='kafka', source_name='transactions')
  [Tool] search_docs(query='sliding window kafka source', framework='flink')
  [Tool] generate_pipeline(pipeline_type='flink', spec='...')
  [Tool] validate_syntax(code='...')
  [Tool] dry_run(code='...', pipeline_type='flink', sample_size=100)
  [Tool] write_output(filename='velocity_fraud_detector', code='...', architecture_doc='...', tests='...')

[Agent] Complete!
Generated:
  output/velocity_fraud_detector.py
  output/velocity_fraud_detector.md
  output/velocity_fraud_detector_test.py
```

## Output

The agent produces a complete PyFlink job with:
- Kafka source with watermark strategy
- `keyBy(card_id)` + `SlidingEventTimeWindows(60s, 10s slide)`
- `ProcessWindowFunction` emitting alerts when count > 10
- Kafka sink to `fraud-alerts` topic
- Checkpointing enabled
- All configs via environment variables
