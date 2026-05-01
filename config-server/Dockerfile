FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

COPY pyproject.toml poetry.lock* ./

RUN uv pip compile pyproject.toml --no-header -o requirements.txt && \
    uv pip install --system --no-cache -r requirements.txt

COPY app.py .

EXPOSE 8085

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8085"]
