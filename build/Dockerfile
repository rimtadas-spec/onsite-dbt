ARG BASE_IMAGE=python:3.11.13-slim-bookworm

FROM ${BASE_IMAGE}

WORKDIR /dbt

RUN apt-get update && \
    apt-get install -y git && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*
RUN pip install dbt-core==1.8.7
ENV DBT_PROFILES_DIR=/dbt/profile

RUN /usr/local/bin/python -m pip install --upgrade pip


COPY ./requirements.txt requirements.txt

RUN pip install -r requirements.txt

COPY . /dbt/

RUN dbt deps

ENTRYPOINT ["dbt"]
CMD ["--help"]
