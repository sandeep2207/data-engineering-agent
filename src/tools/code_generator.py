"""
Code Generator — delegates to Claude for actual code generation.
The agent calls this tool to trigger structured code output.
"""


def generate_pipeline(pipeline_type: str, spec: str, schema: dict = None) -> dict:
    """
    Signals to the agent to generate pipeline code.
    The actual code is produced by Claude in the next turn using the spec + schema context.
    """
    return {
        "status": "ready",
        "pipeline_type": pipeline_type,
        "spec": spec,
        "schema_provided": schema is not None,
        "instruction": (
            f"Generate a complete, production-ready {pipeline_type} pipeline for the following spec. "
            f"Use the schema fields exactly as provided. "
            f"Include imports, error handling, logging, type hints, and a __main__ block. "
            f"Spec: {spec}"
        ),
    }
