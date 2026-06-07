# CFTC Commitments of Traders MCP connector — for public hosting.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py .
ENV MCP_TRANSPORT=http HOST=0.0.0.0
# No API key needed (CFTC Socrata is free & open). Optional:
#   CFTC_APP_TOKEN=your_socrata_token   (raises rate limits)
#   CFTC_MAX_RPS=3
# PORT is injected by the host; the server binds to it automatically.
CMD ["python", "server.py"]
