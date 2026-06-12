"""
Data Engineering Agent — Claude-powered pipeline generator

Uses Claude's tool use API in a loop to:
1. Inspect source schema
2. Search relevant docs
3. Generate Flink / PySpark code
4. Validate syntax
5. Dry-run against sample data
6. Write output files
"""

import os
import json
import anthropic
from pathlib import Path

from tools.schema_inspector import inspect_schema
from tools.code_generator import generate_pipeline
from tools.validator import validate_syntax
from tools.dry_runner import dry_run
from tools.doc_search import search_docs
from prompts.system_prompt import SYSTEM_PROMPT

client = anthropic.Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"])
MODEL = "claude-sonnet-4-6"
OUTPUT_DIR = Path("output")
OUTPUT_DIR.mkdir(exist_ok=True)

TOOLS = [
    {
        "name": "inspect_schema",
        "description": "Inspect the schema of a Kafka topic or Parquet file to understand field names, types, and sample values before generating code.",
        "input_schema": {
            "type": "object",
            "properties": {
                "source_type": {"type": "string", "enum": ["kafka", "parquet", "json"], "description": "Type of data source"},
                "source_name": {"type": "string", "description": "Kafka topic name or file path"},
            },
            "required": ["source_type", "source_name"],
        },
    },
    {
        "name": "search_docs",
        "description": "Search Flink or Spark documentation for relevant APIs, operators, and code patterns needed for the pipeline.",
        "input_schema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Documentation search query"},
                "framework": {"type": "string", "enum": ["flink", "spark"], "description": "Which framework docs to search"},
            },
            "required": ["query", "framework"],
        },
    },
    {
        "name": "generate_pipeline",
        "description": "Generate a complete Flink or PySpark pipeline based on the spec, schema, and doc context.",
        "input_schema": {
            "type": "object",
            "properties": {
                "pipeline_type": {"type": "string", "enum": ["flink", "pyspark"]},
                "spec": {"type": "string", "description": "Full pipeline specification including source, transforms, and sink"},
                "schema": {"type": "object", "description": "Schema info from inspect_schema"},
            },
            "required": ["pipeline_type", "spec"],
        },
    },
    {
        "name": "validate_syntax",
        "description": "Validate the syntax of generated Python code using AST parsing.",
        "input_schema": {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Python code to validate"},
            },
            "required": ["code"],
        },
    },
    {
        "name": "dry_run",
        "description": "Execute the generated pipeline in dry-run mode against a small sample of data to verify it runs without errors.",
        "input_schema": {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Pipeline code to dry-run"},
                "pipeline_type": {"type": "string", "enum": ["flink", "pyspark"]},
                "sample_size": {"type": "integer", "default": 100},
            },
            "required": ["code", "pipeline_type"],
        },
    },
    {
        "name": "write_output",
        "description": "Write the final generated pipeline code, architecture doc, and unit tests to the output directory.",
        "input_schema": {
            "type": "object",
            "properties": {
                "filename": {"type": "string", "description": "Base filename (without extension)"},
                "code": {"type": "string", "description": "Pipeline code"},
                "architecture_doc": {"type": "string", "description": "Architecture documentation in Markdown"},
                "tests": {"type": "string", "description": "Unit test code"},
            },
            "required": ["filename", "code"],
        },
    },
]


def handle_tool_call(tool_name: str, tool_input: dict) -> str:
    print(f"  [Tool] {tool_name}({', '.join(f'{k}={repr(v)[:40]}' for k, v in tool_input.items())})")

    if tool_name == "inspect_schema":
        result = inspect_schema(**tool_input)
    elif tool_name == "search_docs":
        result = search_docs(**tool_input)
    elif tool_name == "generate_pipeline":
        result = generate_pipeline(**tool_input)
    elif tool_name == "validate_syntax":
        result = validate_syntax(**tool_input)
    elif tool_name == "dry_run":
        result = dry_run(**tool_input)
    elif tool_name == "write_output":
        filename = tool_input["filename"]
        code = tool_input["code"]
        arch_doc = tool_input.get("architecture_doc", "")
        tests = tool_input.get("tests", "")

        (OUTPUT_DIR / f"{filename}.py").write_text(code)
        if arch_doc:
            (OUTPUT_DIR / f"{filename}.md").write_text(arch_doc)
        if tests:
            (OUTPUT_DIR / f"{filename}_test.py").write_text(tests)

        result = {
            "status": "ok",
            "files": [f for f in [
                f"output/{filename}.py",
                f"output/{filename}.md" if arch_doc else None,
                f"output/{filename}_test.py" if tests else None,
            ] if f],
        }
    else:
        result = {"error": f"Unknown tool: {tool_name}"}

    return json.dumps(result)


def run_agent(user_prompt: str, pipeline_type: str = "flink") -> str:
    print(f"\n[Agent] Starting pipeline generation...")
    print(f"[Agent] Type: {pipeline_type}")
    print(f"[Agent] Prompt: {user_prompt[:100]}...\n")

    messages = [
        {
            "role": "user",
            "content": f"Pipeline type: {pipeline_type}\n\nRequirement: {user_prompt}"
        }
    ]

    while True:
        response = client.messages.create(
            model=MODEL,
            max_tokens=4096,
            system=SYSTEM_PROMPT,
            tools=TOOLS,
            messages=messages,
        )

        messages.append({"role": "assistant", "content": response.content})

        if response.stop_reason == "end_turn":
            final_text = next(
                (b.text for b in response.content if hasattr(b, "text")), ""
            )
            print(f"\n[Agent] Complete!\n")
            print(final_text)
            return final_text

        if response.stop_reason == "tool_use":
            tool_results = []
            for block in response.content:
                if block.type == "tool_use":
                    result = handle_tool_call(block.name, block.input)
                    tool_results.append({
                        "type": "tool_result",
                        "tool_use_id": block.id,
                        "content": result,
                    })

            messages.append({"role": "user", "content": tool_results})
        else:
            print(f"[Agent] Unexpected stop reason: {response.stop_reason}")
            break

    return ""


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Data Engineering Agent")
    parser.add_argument("--prompt", type=str, help="Pipeline description")
    parser.add_argument("--type", type=str, default="flink", choices=["flink", "pyspark"])
    parser.add_argument("--interactive", action="store_true", help="Interactive mode")
    args = parser.parse_args()

    if args.interactive:
        print("Data Engineering Agent — Interactive Mode")
        print("Type 'exit' to quit\n")
        while True:
            prompt = input("Describe your pipeline: ").strip()
            if prompt.lower() == "exit":
                break
            ptype = input("Type (flink/pyspark) [flink]: ").strip() or "flink"
            run_agent(prompt, pipeline_type=ptype)
    elif args.prompt:
        run_agent(args.prompt, pipeline_type=args.type)
    else:
        parser.print_help()
