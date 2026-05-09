FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Generate the protobuf file just in case it's not up to date
RUN python -m grpc_tools.protoc -I. --python_out=. messages.proto

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
