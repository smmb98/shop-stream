FROM python:3.11-slim

WORKDIR /app

# psycopg2-binary talks to Postgres; statistics for percentile latency.
RUN pip install --no-cache-dir psycopg2-binary==2.9.9

COPY loadtest.py /app/loadtest.py

# Run once and exit (restart: "no" in compose). The script prints a report and
# exits with 0 when done.
CMD ["python", "/app/loadtest.py"]
