FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. app/scheduler.proto
RUN useradd --create-home service
USER service
EXPOSE 8080 50051
CMD ["uvicorn","app.api:app","--host","0.0.0.0","--port","8080"]
