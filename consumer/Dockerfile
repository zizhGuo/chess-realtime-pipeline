FROM python:3.12-slim
WORKDIR /app
RUN pip install confluent-kafka
COPY consume_tags.py .
CMD ["python", "consume_tags.py"]
