FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY linkflux ./linkflux

RUN useradd --system --uid 10001 linkflux
USER linkflux

EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s \
  CMD python -c "import urllib.request,sys; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=4)" || exit 1

ENTRYPOINT ["python", "-m", "linkflux"]
CMD ["serve"]

LABEL org.opencontainers.image.source="https://github.com/ty-fi/linkflux" \
      org.opencontainers.image.description="Miniflux sidecar that aggregates links cited across your feeds" \
      org.opencontainers.image.licenses="MIT"
