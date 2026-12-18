FROM python:3.13.3-slim-bookworm@sha256:56a11364ffe0fee3bd60af6d6d5209eba8a99c2c16dc4c7c5861dc06261503cc
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt requirements-test.txt ./
RUN pip install --no-cache-dir -r requirements-test.txt
COPY nimbus nimbus
COPY config config
COPY data data
COPY tools tools
COPY tests tests
COPY reports/EXPERIMENT.md reports/EXPERIMENT.md
RUN groupadd -g 10001 nimbus && useradd -u 10001 -g nimbus nimbus \
    && install -d -o nimbus -g nimbus /state
USER 10001:10001
