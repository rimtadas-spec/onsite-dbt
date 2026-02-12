"""
llm_client.py

PURPOSE
-------
A very small wrapper around whichever LLM provider you use.

WHY WE NEED THIS FILE
---------------------
We want the main FastAPI service to be provider-agnostic.
Today we can test with OpenAI, but later your company might use:
- Azure OpenAI
- an internal LLM gateway
- a self-hosted model

So we isolate the provider logic here.

CURRENT IMPLEMENTATION
----------------------
Uses OpenAI SDK (Responses API) for quick local testing.

REQUIREMENTS
------------
pip install openai
Set environment variable:
  OPENAI_API_KEY
"""

import os


def generate_sql_from_llm(prompt: str, model: str = "gpt-4.1") -> str:
    """
    Call the LLM to generate SQL for a given prompt.

    Parameters
    ----------
    prompt: str
        Full prompt text including schema + joins + question.
    model: str
        Which model to use. Default is "gpt-4.1" (adjust to your org).

    Returns
    -------
    sql: str
        The LLM output text (expected to be SQL only, per prompt rules).
    """

    # Read API key from environment (so secrets never go into git)
    api_key = os.getenv("OPENAI_API_KEY")
    if not api_key:
        raise RuntimeError("OPENAI_API_KEY is not set in environment variables.")

    # Import OpenAI SDK lazily so this module can still load even if
    # openai isn't installed (useful in some environments).
    try:
        from openai import OpenAI
    except Exception as e:
        raise RuntimeError("OpenAI SDK not installed. Run: pip install openai") from e

    # Create API client
    client = OpenAI(api_key=api_key)

    # Call the model using the Responses API.
    # We use 'input' with a single string prompt for simplicity.
    resp = client.responses.create(
        model=model,
        input=prompt,
    )

    # resp.output_text is a convenience accessor with the final text output.
    return resp.output_text.strip()
