# SQL Agent API

## Overview

The SQL Agent API is a lightweight internal service that converts natural language
analytics questions into **safe, governed Starburst/Trino SQL**.

It uses:

- dbt-exported metadata (schema + joins)
- A structured LLM prompt
- Strict guardrails
- A controlled table allowlist

The agent does NOT execute SQL.
It only generates SQL.

---

# Architecture

User Question  
↓  
FastAPI `/ask` endpoint  
↓  
Load dbt metadata (YAML)  
↓  
Build structured prompt  
↓  
Call LLM  
↓  
Apply guardrails  
↓  
Return SQL + warnings  

---

# Why This Exists

LLMs will otherwise:
- invent tables
- invent joins
- ignore grain
- produce unsafe SQL

We prevent that by:

1. Exporting dbt metadata via `extract_ai_metadata.py`
2. Injecting that metadata into the prompt
3. Validating generated SQL against hard safety rules



