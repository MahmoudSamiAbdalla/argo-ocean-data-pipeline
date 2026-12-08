# One image for the pipeline and the dashboard.
# Why Docker: same environment on every machine (no "works on my laptop").
FROM python:3.11-slim

# Microsoft ODBC driver 18 so pyodbc can talk to SQL Server
RUN apt-get update && apt-get install -y --no-install-recommends curl gnupg unixodbc-dev ca-certificates \
 && curl -sSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft.gpg \
 && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" > /etc/apt/sources.list.d/mssql-release.list \
 && apt-get update && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY argo_phase1.py argo_phase2.py argo_dashboard.py ./
EXPOSE 8501
# default: run the dashboard; the pipeline service overrides the command
CMD ["streamlit", "run", "argo_dashboard.py", "--server.address=0.0.0.0"]
