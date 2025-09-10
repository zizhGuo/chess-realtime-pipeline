FROM python:3.12-slim
WORKDIR /app
RUN pip install confluent-kafka
COPY produce_xml.py .
CMD ["python", "produce_xml.py"]
