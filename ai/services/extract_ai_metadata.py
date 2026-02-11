"""
extract_ai_metadata.py

PURPOSE
-------
This script exports a *safe, LLM-friendly* metadata package from dbt artifacts.

It reads:
  - target/manifest.json  (dbt's compiled project graph: models, columns, tests, etc.)
  - target/catalog.json   (dbt's catalog of built relations: database/schema/table + column types)

and writes:
  - ai/metadata/ai_schema.yaml  (models + columns + types + descriptions + nullability + grain)
  - ai/metadata/ai_joins.yaml   (allowed joins inferred from dbt tests)

WHY WE NEED THIS
----------------
When you ask an LLM to generate SQL, it will otherwise "guess" tables/columns/joins.
We prevent that by giving it:
  - the exact schema (tables/columns/types/descriptions)
  - the allowed join graph (from dbt relationship tests)
  - grain keys (from composite uniqueness tests)

This file is *repo-local* and runs after dbt has produced target/manifest.json and target/catalog.json.

ASSUMPTIONS
-----------
- You run dbt with docs generation, so target/manifest.json exists:
    dbt docs generate
- You use custom generic tests:
    - unique_combination_of_columns
    - relationships_composite
  and dbt stores them into manifest.json (test nodes)

- You want to expose ONLY marts to the AI (ons_mrt).
  (We filter models by their original file path.)

USAGE
-----
1) Run dbt first to produce artifacts:
     dbt docs generate

2) Run this script from dbt project root:
     python ai/services/extract_ai_metadata.py

3) Confirm outputs:
     ai/metadata/ai_schema.yaml
     ai/metadata/ai_joins.yaml
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import yaml


# =============================================================================
# PATH CONFIGURATION
# =============================================================================
TARGET_DIR = Path("target")
MANIFEST_PATH = TARGET_DIR / "manifest.json"
CATALOG_PATH = TARGET_DIR / "catalog.json"

OUT_DIR = Path("ai/metadata")
OUT_DIR.mkdir(parents=True, exist_ok=True)

OUT_SCHEMA = OUT_DIR / "ai_schema.yaml"
OUT_JOINS = OUT_DIR / "ai_joins.yaml"


# =============================================================================
# FILTER RULES (SAFE DEFAULTS)
# =============================================================================
# Only expose marts to the AI
INCLUDE_PATH_CONTAINS = ("/models/analytics/ons_mrt/",)

# Never expose staging/raw/archive/testing layers
EXCLUDE_PATH_CONTAINS = (
    "/models/analytics/ons_stg/",
    "/models/analytics/ons_raw/",
    "/z_archive/",
    "/z_testing/",
)

# Optional tag whitelist (off for MVP)
REQUIRE_TAG = False
REQUIRED_TAG = "ai_exposed"

# =============================================================================
# HARD MODEL WHITELIST FOR MVP (AI WILL SEE ONLY THESE)
# =============================================================================
ALLOWED_MODELS = {"fct_user_session", "dim_user_session"}


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================
def load_json(path: Path) -> Dict[str, Any]:
    """Load a JSON file from disk."""
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def normalize_path(p: str) -> str:
    """
    Normalize file paths from dbt artifacts.

    - dbt can store Windows paths like: models\\analytics\\ons_mrt\\model.sql
    - We convert to a forward-slash path: /models/analytics/ons_mrt/model.sql
    """
    return "/" + (p or "").replace("\\", "/").lstrip("/")


def is_allowed_model(node: Dict[str, Any]) -> bool:
    """
    Decide whether a dbt node (model) is allowed to be exported to AI metadata.
    """
    if node.get("resource_type") != "model":
        return False

    path = normalize_path(node.get("original_file_path", ""))

    if any(x in path for x in EXCLUDE_PATH_CONTAINS):
        return False

    if not any(x in path for x in INCLUDE_PATH_CONTAINS):
        return False

    if REQUIRE_TAG:
        tags = node.get("tags", []) or []
        if REQUIRED_TAG not in tags:
            return False

    return True


def get_catalog_node(catalog: Dict[str, Any], unique_id: str) -> Dict[str, Any]:
    """
    Fetch the corresponding node from catalog.json by dbt unique_id.
    Example unique_id:
      model.onsite_dbt.fct_user_session
    """
    return (catalog.get("nodes", {}) or {}).get(unique_id) or {}


def extract_relation_info(cnode: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """
    Extract relation metadata from a catalog node:
      database/schema/name/type and a pre-built fqn.
    """
    md = cnode.get("metadata", {}) or {}
    db = md.get("database")
    schema = md.get("schema")
    name = md.get("name")
    typ = md.get("type")

    fqn = f"{db}.{schema}.{name}" if db and schema and name else None

    return {"database": db, "schema": schema, "name": name, "type": typ, "fqn": fqn}


def extract_column_types(cnode: Dict[str, Any]) -> Dict[str, str]:
    """
    Extract column types from catalog.json.
    Returns:
      { "event_date": "date", "user_id": "varchar", ... }
    """
    cols = cnode.get("columns", {}) or {}
    return {k: (v.get("type") or "UNKNOWN") for k, v in cols.items()}


def _extract_ref_name(s: str) -> Optional[str]:
    """
    Extract model name from strings like:
      "ref('dim_user_session')" or "{{ ref('dim_user_session') }}"
    """
    if not s:
        return None
    m = re.search(r"ref\(\s*'([^']+)'\s*\)", str(s))
    return m.group(1) if m else None


# =============================================================================
# TEST EXTRACTION
# =============================================================================
def extract_grain_keys(manifest: Dict[str, Any]) -> Dict[str, List[str]]:
    """
    Extract grain keys from your custom test:
      unique_combination_of_columns
    Returns:
      { "fct_user_session": ["session_id_adj", "event_date"], ... }
    """
    grains: Dict[str, List[str]] = {}
    nodes = manifest.get("nodes", {}) or {}

    for _, node in nodes.items():
        if node.get("resource_type") != "test":
            continue

        meta = node.get("test_metadata") or {}
        if meta.get("name") != "unique_combination_of_columns":
            continue

        kwargs = meta.get("kwargs") or {}
        comb = kwargs.get("combination_of_columns")
        if not comb:
            continue

        depends = (node.get("depends_on") or {}).get("nodes", []) or []
        model_nodes = [d for d in depends if isinstance(d, str) and d.startswith("model.")]
        if not model_nodes:
            continue

        model_node = nodes.get(model_nodes[0]) or {}
        model_name = model_node.get("name")
        if model_name:
            grains[model_name] = [str(c) for c in comb]

    return grains


def extract_not_null_columns(manifest: Dict[str, Any]) -> Dict[str, Set[str]]:
    """
    Robustly detect NOT NULL constraints by scanning test nodes.

    Returns:
      { "dim_user_session": {"session_id_adj", "event_date"}, ... }
    """
    nodes = manifest.get("nodes", {}) or {}
    result: Dict[str, Set[str]] = {}

    for _, tnode in nodes.items():
        if tnode.get("resource_type") != "test":
            continue

        meta = tnode.get("test_metadata") or {}
        if meta.get("name") != "not_null":
            continue

        depends = (tnode.get("depends_on") or {}).get("nodes", []) or []
        model_nodes = [d for d in depends if isinstance(d, str) and d.startswith("model.")]
        if not model_nodes:
            continue

        model_node = nodes.get(model_nodes[0]) or {}
        model_name = model_node.get("name")
        col_name = tnode.get("column_name")

        if model_name and col_name:
            result.setdefault(model_name, set()).add(str(col_name))

    return result


def extract_joins(manifest: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Extract allowed joins from manifest test nodes.

    Key fix:
    - For relationships_composite, do NOT infer from depends_on order.
      Use kwargs['model'] to identify the tested model.
    """
    joins: List[Dict[str, Any]] = []
    nodes = manifest.get("nodes", {}) or {}

    for _, node in nodes.items():
        if node.get("resource_type") != "test":
            continue

        meta = node.get("test_metadata") or {}
        test_name = meta.get("name")
        kwargs = meta.get("kwargs") or {}

        # Composite join (custom test)
        if test_name == "relationships_composite":
            to = kwargs.get("to")
            mapping = kwargs.get("field_mapping") or []

            from_model = _extract_ref_name(kwargs.get("model", ""))

            on = []
            for m in mapping:
                if m.get("from") and m.get("to"):
                    on.append({"from": str(m["from"]), "to": str(m["to"])})

            if from_model and to and on:
                joins.append({
                    "from_model": from_model,
                    "to": str(to),
                    "on": on,
                    "type": "composite",
                })
            continue

        # Single-column join (built-in)
        if test_name == "relationships":
            to = kwargs.get("to")
            field = kwargs.get("field")
            from_col = node.get("column_name")

            depends = (node.get("depends_on") or {}).get("nodes", []) or []
            model_nodes = [d for d in depends if isinstance(d, str) and d.startswith("model.")]
            if not model_nodes:
                continue

            model_node = nodes.get(model_nodes[0]) or {}
            from_model = model_node.get("name")

            if from_model and to and field and from_col:
                joins.append({
                    "from_model": from_model,
                    "to": str(to),
                    "on": [{"from": str(from_col), "to": str(field)}],
                    "type": "single",
                })

    return joins


# =============================================================================
# MAIN
# =============================================================================
def main() -> None:
    if not MANIFEST_PATH.exists():
        raise FileNotFoundError(
            "target/manifest.json not found. Run: dbt docs generate (or dbt compile) first."
        )

    manifest = load_json(MANIFEST_PATH)
    catalog = load_json(CATALOG_PATH) if CATALOG_PATH.exists() else {}
    nodes = manifest.get("nodes", {}) or {}

    # Pre-compute NOT NULL columns (works even with severity: warn)
    not_null_map = extract_not_null_columns(manifest)

    schema_output: Dict[str, Any] = {}

    # -----------------------------
    # Export schema for allowed models
    # -----------------------------
    for unique_id, node in nodes.items():
        if not is_allowed_model(node):
            continue

        model_name = node.get("name")
        if not model_name:
            continue

        # MVP model whitelist
        if model_name not in ALLOWED_MODELS:
            continue

        cnode = get_catalog_node(catalog, unique_id)
        relation = extract_relation_info(cnode)
        col_types = extract_column_types(cnode)

        columns: Dict[str, Any] = {}
        for col_name, col_meta in (node.get("columns", {}) or {}).items():
            has_not_null = col_name in not_null_map.get(model_name, set())
            columns[col_name] = {
                "type": col_types.get(col_name, "UNKNOWN"),
                "description": (col_meta.get("description") or "").strip(),
                "nullable": not has_not_null,
            }

        schema_output[model_name] = {
            "dbt_unique_id": unique_id,
            "path": node.get("original_file_path"),
            "description": (node.get("description") or "").strip(),
            "relation": relation,
            "columns": columns,
        }

    # Attach grain keys (if present)
    grains = extract_grain_keys(manifest)
    for model_name, cols in grains.items():
        if model_name in schema_output:
            schema_output[model_name]["grain"] = cols

    # Export join rules
    joins = extract_joins(manifest)

    # Write outputs
    with open(OUT_SCHEMA, "w", encoding="utf-8") as f:
        yaml.safe_dump(schema_output, f, sort_keys=False, allow_unicode=True)

    with open(OUT_JOINS, "w", encoding="utf-8") as f:
        yaml.safe_dump({"joins": joins}, f, sort_keys=False, allow_unicode=True)

    print(f"✅ Wrote {OUT_SCHEMA} ({len(schema_output)} models)")
    print(f"✅ Wrote {OUT_JOINS} ({len(joins)} joins)")
    if not joins:
        print(
            "⚠️ No joins found. Make sure your relationships_composite test exists under fct_user_session "
            "and rerun: dbt docs generate"
        )


if __name__ == "__main__":
    main()
