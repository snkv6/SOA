FROM python:3.12-slim AS generate
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless && rm -rf /var/lib/apt/lists/*
WORKDIR /src
RUN pip install --no-cache-dir openapi-generator-cli==7.26.0
COPY openapi ./openapi
RUN openapi-generator-cli generate -i openapi/openapi.yaml -g python-fastapi -o /tmp/openapi-build \
    --additional-properties=packageName=generated \
    --global-property=apiTests=false,modelTests=false \
    && mv /tmp/openapi-build/src/generated ./generated

FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=generate /src/generated ./generated
COPY app ./app
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
