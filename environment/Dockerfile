FROM python:3.11.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    BROKERSTREAM_DB_PATH=/tmp/brokerstream_eval.db

WORKDIR /workspace

COPY requirements.txt /workspace/requirements.txt
# Zero mandatory runtime deps; pytest included for Harbor compatibility
RUN pip install --no-cache-dir -r /workspace/requirements.txt

# Copy ONLY unsolved baseline app; solution/, tests/, and rubric/ are intentionally excluded.
COPY app /workspace/app

CMD ["python3", "-m", "unittest", "--help"]
