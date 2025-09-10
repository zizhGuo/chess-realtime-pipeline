#!/usr/bin/env bash
set -euo pipefail
JAR=/jars/flink-job-1.0-SNAPSHOT.jar
docker compose exec flink-jobmanager /opt/flink/bin/flink run -c com.example.PipelineJob $JAR
