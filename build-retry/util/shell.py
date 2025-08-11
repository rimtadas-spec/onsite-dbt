"""
Shell tools which can be used to wrap CLI tools like dbt in python wrappers
"""

import subprocess
import sys
from loguru import logger
import select

def run_command(command):
    """
    Run the command in shell and capture the output while still streaming it to stdout
    """
    logger.info(f"Running command: {command}")
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, shell=True)
    full_output = []

    while True:
        reads = [process.stdout.fileno(), process.stderr.fileno()]
        ret = select.select(reads, [], [])

        for fd in ret[0]:
            if fd == process.stdout.fileno():
                output = process.stdout.readline()
                if output:
                    logger.info(output.strip())
                    full_output.append(output.strip())
            if fd == process.stderr.fileno():
                error = process.stderr.readline()
                if error:
                    logger.error(error.strip(), file=sys.stderr)
                    full_output.append(error.strip())

        # Check if the process has terminated
        if process.poll() is not None:
            break

    # Capture any remaining output
    while process.stdout.readable():
        output = process.stdout.readline()
        if output:
            logger.info(output.strip())
            full_output.append(output.strip())
        else:
            break

    while process.stderr.readable():
        error = process.stderr.readline()
        if error:
            logger.error(error.strip(), file=sys.stderr)
            full_output.append(error.strip())
        else:
            break

    return_code = process.poll()
    return "\n".join(full_output), return_code
