import os
from util import dbt_run


selector = os.getenv("SELECTOR", "")
target = os.getenv("TARGET", "starburst-prod")
dbt_vars = os.getenv("VARS", "")
max_retries = int(os.getenv("MAX_RETRIES", "5"))
operation = os.getenv("OPERATION", "run")
exclude = os.getenv("EXCLUDE", "")
raise_error = os.getenv("RAISE_ERROR", "false")
if "DBT_ENV_SECRET_TRINO_PASSWORD" not in os.environ.keys():
    # We use the DBT_ENV_SECRET_TRINO_PASSWORD internally as it prevents a full reparse between invokations when the environment variable for the password is prepended with DBT_ENV_SECRET_
    # Otherwise it would be considered a change in the profiles yml and trigger a re-parse
    os.environ["DBT_ENV_SECRET_TRINO_PASSWORD"] = os.getenv("DBT_ENV_STARBURST_OSA_PASSWORD")

_raise_error = True
if raise_error.lower() == "false":
    _raise_error = False
dbt_run(selector, operation=operation, dbt_vars=dbt_vars, max_retries=max_retries, exclude=exclude, raise_error=_raise_error, target=target, username="onsite_user", password=os.getenv("DBT_ENV_SECRET_TRINO_PASSWORD"))
