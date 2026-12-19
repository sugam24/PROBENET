FROM apache/airflow:3.2.2-python3.13@sha256:bef4d135ec7b64658cf64089973edd62cab8fd72203f280c7e0952213c17d912

COPY --from=ghcr.io/astral-sh/uv:0.13.10@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f /uv /usr/local/bin/uv

USER root
RUN mkdir -p /opt/probenet && chown airflow:root /opt/probenet
USER airflow
WORKDIR /opt/probenet

ENV UV_LINK_MODE=copy
COPY --chown=airflow:root .python-version pyproject.toml uv.lock README.md ./
COPY --chown=airflow:root warehouse/.python-version warehouse/pyproject.toml warehouse/uv.lock ./warehouse/
RUN uv sync --locked --no-dev --no-install-project \
    && uv sync --locked --project warehouse --no-dev

COPY --chown=airflow:root src ./src
RUN uv sync --locked --no-dev

COPY --chown=airflow:root config ./config
COPY --chown=airflow:root warehouse ./warehouse
COPY --chown=airflow:root orchestration/dags ./orchestration/dags
