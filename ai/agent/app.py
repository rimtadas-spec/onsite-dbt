"""
app.py

PURPOSE
-------
This file creates a small HTTP API ("SQL Agent") that turns natural language
analytics questions into safe Starburst/Trino SQL.

WHAT IT DOES (HIGH LEVEL)
-------------------------
1) Loads curated metadata exported from dbt:
   - ai/metadata/ai_schema.yaml (tables + columns + types + descriptions)
   - ai/metadata/ai_joins.yaml  (allowed joins inferred from dbt tests)
2) Builds a strict prompt using:
   - ai/prompts/sql_generator.txt
3) Calls an LLM (via llm_client.py) to generate SQL.
4) Applies guardrails (via guardrails.py).
5) Returns SQL + warnings to the caller.

WHY THIS IS SAFE
----------------
- The prompt is schema-restricted.
- The join graph is restricted.
- Guardrails catch forbidden keywords and disallowed table usage.
- We can expand to more tables safely by widening ALLOWED_TABLES and metadata.

MVP SCOPE
---------
Currently supports only:
- fct_user_session
- dim_user_session
"""

from pathlib import Path

import yaml
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from ai.agent.guardrails import validate_sql
from ai.agent.llm_client import generate_sql_from_llm


# -----------------------------------------------------------------------------
# FILE PATHS
# -----------------------------------------------------------------------------
# These YAML files are produced by:
#   dbt docs generate
#   python ai/services/extract_ai_metadata.py
SCHEMA_PATH = Path("ai/metadata/ai_schema.yaml")
JOINS_PATH = Path("ai/metadata/ai_joins.yaml")

# Prompt template that describes rules and injects schema/join YAML
PROMPT_PATH = Path("ai/prompts/sql_generator.txt")


# -----------------------------------------------------------------------------
# CREATE FASTAPI APP
# -----------------------------------------------------------------------------
# This object holds all HTTP routes like /ask and /health.
app = FastAPI(title="SQL Agent API", version="0.1.0")


# -----------------------------------------------------------------------------
# REQUEST MODEL (JSON INPUT)
# -----------------------------------------------------------------------------
class AskRequest(BaseModel):
    """
    Defines the JSON request body for POST /ask.

    Example:
      { "question": "What % of users returned every week in last 1 year?" }
    """
    question: str

    # Optional model override. Useful if you want to test multiple models.
    model: str | None = None


# -----------------------------------------------------------------------------
# SMALL UTILS
# -----------------------------------------------------------------------------
def load_yaml(path: Path):
    """
    Load YAML from a file into a Python object.

    Raises a clear error if the file does not exist,
    so the user knows they must run metadata generation first.
    """
    if not path.exists():
        raise RuntimeError(
            f"{path} not found. "
            "Run: dbt docs generate + python ai/services/extract_ai_metadata.py"
        )
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_prompt(question: str) -> str:
    """
    Build the final prompt string to send to the LLM.

    Steps:
    - load schema yaml
    - load joins yaml
    - load prompt template text
    - replace placeholders in the template with actual YAML and question
    """
    if not PROMPT_PATH.exists():
        raise RuntimeError(
            f"{PROMPT_PATH} not found. Create ai/prompts/sql_generator.txt first."
        )

    schema = load_yaml(SCHEMA_PATH)
    joins = load_yaml(JOINS_PATH)

    template = PROMPT_PATH.read_text(encoding="utf-8")

    # Convert python objects back into YAML strings for LLM context.
    schema_yaml = yaml.safe_dump(schema, sort_keys=False, allow_unicode=True)
    joins_yaml = yaml.safe_dump(joins, sort_keys=False, allow_unicode=True)

    # Replace placeholders with actual content.
    return (
        template.replace("{{SCHEMA}}", schema_yaml)
        .replace("{{JOINS}}", joins_yaml)
        .replace("{{QUESTION}}", question.strip())
    )


# -----------------------------------------------------------------------------
# HEALTH CHECK ENDPOINT
# -----------------------------------------------------------------------------
@app.get("/health")
def health():
    """
    Lightweight endpoint used by Kubernetes / load balancers
    to check if service is up.
    """
    return {"status": "ok"}


# -----------------------------------------------------------------------------
# MAIN ENDPOINT: QUESTION -> SQL
# -----------------------------------------------------------------------------
@app.post("/ask")
def ask_sql(req: AskRequest):
    """
    Convert a natural language question into SQL.

    Returns:
      { "sql": "<generated sql>", "warnings": ["..."] }
    """
    question = (req.question or "").strip()
    if not question:
        raise HTTPException(status_code=400, detail="Question is required.")

    # 1) Build prompt from metadata + question
    prompt = build_prompt(question)

    # 2) Call the LLM
    # Any failures (missing key, network issues) return 500 for now.
    try:
        sql = generate_sql_from_llm(prompt, model=req.model or "gpt-4.1")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    # 3) Validate SQL with guardrails
    warnings = validate_sql(sql)

    # 4) Return result
    return {"sql": sql, "warnings": warnings}
