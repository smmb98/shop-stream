FROM python:3.11-slim

WORKDIR /app

# duckdb for the warehouse, psycopg2-binary to read from Postgres source.
RUN pip install --no-cache-dir \
    duckdb==1.0.0 \
    psycopg2-binary==2.9.9

# Download the Postgres extension at build time, not on every run.
RUN python -c "import duckdb; duckdb.connect().execute('INSTALL postgres')"

COPY run_star_schema.py /app/run_star_schema.py

# Run the star schema builder and report against it once, then exit.
CMD ["python", "/app/run_star_schema.py"]