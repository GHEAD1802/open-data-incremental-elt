FROM python:3.12-slim
WORKDIR /app
COPY . .
CMD ["sh", "-c", "python src/orchestrator.py && python -m unittest discover -s tests -v"]
