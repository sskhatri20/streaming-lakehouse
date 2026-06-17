FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /dbt
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# dbt deps resolves packages listed in packages.yml (none yet, but future-proof)
RUN dbt deps --project-dir /dbt --profiles-dir /dbt

ENTRYPOINT ["dbt"]
CMD ["run", "--project-dir", "/dbt", "--profiles-dir", "/dbt"]
