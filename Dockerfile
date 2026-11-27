FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app

COPY pyproject.toml ./
COPY src ./src
RUN pip install .

# Run as an unprivileged user.
RUN useradd --create-home app
USER app

# One image, three services: docker-compose overrides this command.
CMD ["uvicorn", "ratemonitor.api:app", "--host", "0.0.0.0", "--port", "8000"]
