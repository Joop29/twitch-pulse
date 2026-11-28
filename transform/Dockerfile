FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    DBT_PROFILES_DIR=/dbt

WORKDIR /dbt

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Rebuilds the models whenever a new snapshot has fully landed (see run_loop.py).
CMD ["python", "run_loop.py"]
