FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY collector.py dashboard.py ./
RUN useradd --create-home app
USER app
ENTRYPOINT ["python", "collector.py"]
CMD ["sync"]
