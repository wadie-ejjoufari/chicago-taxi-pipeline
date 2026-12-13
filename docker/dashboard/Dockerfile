FROM python:3.12.12-slim@sha256:f3fa41d74a768c2fce8016b98c191ae8c1bacd8f1152870a3f9f87d350920b7c

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false \
    STREAMLIT_SERVER_HEADLESS=true \
    STREAMLIT_CLIENT_TOOLBAR_MODE=viewer

COPY docker/dashboard/requirements.txt docker/dashboard/constraints.txt /tmp/
RUN pip install --no-cache-dir --root-user-action=ignore -r /tmp/requirements.txt -c /tmp/constraints.txt \
    && pip check \
    && useradd --create-home --uid 10001 dashboard

COPY dashboard/ /app/

USER dashboard
WORKDIR /app
EXPOSE 8501

HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=5 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=4)"

CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501"]
