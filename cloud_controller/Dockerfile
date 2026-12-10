FROM gcr.io/google.com/cloudsdktool/google-cloud-cli:592.0.0-stable
RUN apt-get update && apt-get install -y --no-install-recommends python3-venv && rm -rf /var/lib/apt/lists/*
RUN python3 -m venv /opt/controller
COPY controller-requirements.txt /tmp/controller-requirements.txt
RUN /opt/controller/bin/pip install --no-cache-dir -r /tmp/controller-requirements.txt
ENV PATH="/opt/controller/bin:${PATH}" CTR_USE_ADC=1 PYTHONUNBUFFERED=1
WORKDIR /workspace/ctr-final
COPY ctr ctr
COPY scripts scripts
COPY queries queries
COPY artifacts artifacts
ENTRYPOINT ["/opt/controller/bin/python", "scripts/run_full_workflow.py"]
