FROM pipeline
COPY requirements-ingestion.txt .
RUN pip install --no-cache-dir -r requirements-ingestion.txt
ENTRYPOINT ["python", "-m", "uvicorn", "payment.ingestion:app", "--host", "0.0.0.0", "--port", "8080"]
