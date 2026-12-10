FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir streamlit==1.68.0 duckdb==2.0.0 pyarrow==26.0.1 pymongo==4.15.5 pandas==3.1.0 google-cloud-storage==3.17.1
COPY app.py ./
COPY ctr ./ctr
COPY queries ./queries
COPY artifacts/final_evidence ./artifacts/final_evidence
COPY cloud_app/publish.py ./cloud_publish.py
ENV CTR_MONGODB_DATABASE=ctr_final_full
CMD ["sh", "-c", "exec streamlit run app.py --server.address=0.0.0.0 --server.port=${PORT:-8080} --server.headless=true --browser.gatherUsageStats=false"]
