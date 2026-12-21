FROM pipeline
COPY requirements-dashboard.txt requirements-ai.txt ./
RUN pip install --no-cache-dir -r requirements-dashboard.txt
COPY dashboard dashboard
COPY .streamlit .streamlit
ENV PYTHONPATH=/app
ENTRYPOINT ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.headless=true"]
