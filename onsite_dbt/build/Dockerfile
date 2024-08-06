ARG BASE_IMAGE=python:3.11.4-slim-buster

FROM ${BASE_IMAGE}

WORKDIR /dbt

RUN apt-get update && \
    apt-get install -y git && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV DBT_PROFILES_DIR=/dbt/profiles

RUN /usr/local/bin/python -m pip install --upgrade pip

COPY ./requirements.txt requirements.txt

RUN pip install -r requirements.txt

COPY . /dbt/

RUN dbt deps

ENTRYPOINT ["dbt"]
CMD ["--help"]
