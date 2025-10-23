FROM python:3.11-slim

WORKDIR /app

# Copy requirements and install dependencies
COPY gateway-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy shared modules (including proto file)
COPY shared/ ./shared/

# Generate gRPC Python code from proto files with proper package imports
RUN python -m grpc_tools.protoc \
    -I. \
    --python_out=. \
    --grpc_python_out=. \
    --pyi_out=. \
    shared/processor.proto

# Copy application code
COPY gateway-service/ .

# Expose port
EXPOSE 9980

# Set OpenTelemetry environment variables (equivalent to Java agent configuration)
ENV OTEL_SERVICE_NAME=gateway-service
ENV OTEL_SERVICE_VERSION=1.0.0
ENV OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-test-collector:5318
ENV OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
ENV OTEL_TRACES_EXPORTER=otlp
ENV OTEL_METRICS_EXPORTER=otlp
ENV OTEL_LOGS_EXPORTER=otlp
ENV OTEL_RESOURCE_ATTRIBUTES=service.version=1.0.0,service.namespace=observability
ENV OTEL_PROPAGATORS=tracecontext,baggage

# Start with automatic instrumentation (equivalent to Java agent)
CMD ["opentelemetry-instrument", "python", "-m", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "9980"]
