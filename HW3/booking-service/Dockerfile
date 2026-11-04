FROM python:3.12-slim
WORKDIR /app
COPY booking-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY proto ./proto
RUN python -m grpc_tools.protoc -Igenerated=proto --python_out=. --grpc_python_out=. proto/flight.proto
COPY booking-service/app ./app
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
