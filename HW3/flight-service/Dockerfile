FROM python:3.12-slim
WORKDIR /app
COPY flight-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY proto ./proto
RUN python -m grpc_tools.protoc -Igenerated=proto --python_out=. --grpc_python_out=. proto/flight.proto
COPY flight-service/app ./app
CMD ["python", "-m", "app.main"]
