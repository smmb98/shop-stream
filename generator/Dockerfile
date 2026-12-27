FROM python:3.11-slim

# WORKDIR is the app directory inside the image
WORKDIR /app

# Pin Python package versions exactly. psycopg2-binary talks to Postgres;
# faker generates realistic e-commerce data.
RUN pip install --no-cache-dir \
    psycopg2-binary==2.9.9 \
    faker==21.0.0

# Copy the generator source
COPY main.py /app/main.py

# Run the generator as PID 1. It loops forever until the container stops.
CMD ["python", "-u", "/app/main.py"]
