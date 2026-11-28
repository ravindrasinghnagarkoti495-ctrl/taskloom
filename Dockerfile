FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir .
COPY examples ./examples

CMD ["taskloom", "worker", "examples.tasks:app", "-q", "critical,default,emails", "-c", "8"]
