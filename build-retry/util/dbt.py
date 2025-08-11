"""
The dbt module contains wrappers for calling dbt from python. This allows us to introduce some higher level behaviour for error handling and retrying.
"""

import re
import time
import util
import util.shell
import os

from loguru import logger
import sys

logger.remove()
logger.add(sys.stderr, level="INFO")



def dbt_run(selector, operation="run", dbt_vars="", max_retries=5, exclude="", raise_error=True, 
            target="trino-ci", username="", password=""):
    """
    Executes dbt run command with retry mechanism for failed runs.

    Args:
        selector (str): The dbt selector to specify which models to run.
        operation (str): The dbt operation to perform (default is "run").
        dbt_vars (str): Variables to pass to dbt (default is an empty string).
        max_retries (int): Maximum number of retries for failed dbt runs (default is 5).
        exclude (str): Models to exclude from the dbt run (default is an empty string).
        raise_error (bool): Whether to raise an error if the dbt run fails after retries (default is True).
        target (str): The target profile to use for the dbt run (default is "trino-ci").
        azure_connection_string (str): The connection string for the Azure database (default is an empty string).
        username (str): The username for the Azure database (default is an empty string).
        password (str): The password for the Azure database (default is an empty string).

    Returns:
        None

    Raises:
        Exception: If the dbt run fails after the maximum number of retries and raise_error is True.
    """
    retry_selector_parts = selector.split(" ")
    retry_selector = ""
    if selector == "":
        retry_selector += " result:error+ "
    else:
        for part in retry_selector_parts:
            if part != "":
                retry_selector += f" {part},result:error+ "
    if retry_selector.strip() != "":
        retry_selector = f" -s {retry_selector} "
    if selector != "":
        selector = f" -s {selector} "
    exclude_part = ""
    if exclude != "":
        exclude_part = f" --exclude {exclude} "
    if dbt_vars != "":
        vars_part = f"--vars {dbt_vars}"
    else:
        vars_part = ""

    shell_output, exit_status = util.shell.run_command(f"cd /dbt && dbt {operation} {selector} {exclude_part} {vars_part} -t {target} --profiles-dir /dbt/profile")

    if operation == "run":
        for _ in range(max_retries):
            if exit_status != 0:
                time.sleep(60)  # Sleep to allow starburst to recover from service unavailability
                shell_output, exit_status = util.shell.run_command(f"cd /dbt && dbt {operation} {retry_selector} {exclude_part} {vars_part} -t {target} --profiles-dir /dbt/profile --state target")

    if exit_status != 0:
        # Avoid raising here to prevent retries in Airflow. Retries are built in here; Airflow should only retry if the pod fails to start.
        logger.error(f"Terminated with status {exit_status}")
        if raise_error:
            raise Exception(exit_status)


def run_dbt_list(command):
    """Run dbt list command and return output.

    Parameters:
        command (str): DBT command

    Returns:
    List: returns a list with key value pairs
    """
    os.chdir("/dbt")
    output, _ = util.run_command(command)
    if output:
        return [row for row in output.split("\n") if row.startswith('{"database"')]
    return []
