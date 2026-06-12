# Architecture — data-engineering-agent

## Design decisions

### Why tool use instead of a single prompt?

A single prompt asking Claude to "generate a Flink job" produces code that assumes field names. Tool use lets the agent *first inspect the actual schema*, then generate code that uses real field names — eliminating the most common failure mode of LLM-generated data pipelines.

### Why a tool-use loop vs RAG-only?

RAG retrieves static doc chunks. The tool loop is dynamic — the agent decides *which* tools to call and *in what order* based on what it learns at each step. If schema inspection reveals an unexpected field type, the agent can adapt its code generation accordingly.

### Why AST validation before dry-run?

AST parsing is instant and catches syntax errors before spinning up a Spark/Flink session. Dry-run is reserved for runtime errors. This two-stage validation catches ~80% of errors cheaply.

### Why keep tool implementations simple/mocked?

The agent's value is in the orchestration and code generation, not in the tool implementations. In production you'd swap:
- `schema_inspector.py` → Confluent Schema Registry client
- `doc_search.py` → pgvector / Pinecone semantic search over embedded docs
- `dry_runner.py` → local Flink minicluster or `spark-submit --master local`

The interface stays the same — Claude's tool calls don't change.

## Scaling path

- **More frameworks:** add `generate_pipeline` variants for Beam, dbt, Airbyte
- **Better RAG:** embed full Flink/Spark docs into a vector store, replace keyword search
- **Schema registry integration:** connect to Confluent Schema Registry for real schemas
- **CI integration:** run agent in CI to validate pipeline changes before merge
