# README.md


# Project Purpose

This project demonstrates a real-time feature processing architecture for a chess game matchmaking and recommendation system.

Game records are buffered in Kafka, parsed by Flink into features, and stored in Redis to complete the end-to-end pipeline. In the real system, Redis keeps the latest ten games per (user, round) as keys. Another pipeline is triggered when a user initiates matchmaking: Flink retrieves real-time features from Redis, combines them with T+1 offline features, and sends the merged data to an AI inference model.

# Kafka-Flink-AI Demo

An end-to-end **real-time chess game processing demo**, showing how to build a streaming pipeline with **Kafka → Flink (Java) → Redis → Kafka**.
It parses simplified XML chess game logs, extracts features, stores them in Redis, and publishes JSON results to Kafka.


## 1. Demo XML Rules

Located in `producer/samples/demo.xml`. This file simulates a 20-step simplified chess game.

```xml
<round time="1736601234">
  <game>
    <players>
      <player seat="0" id="alice"/>
      <player seat="1" id="bob"/>
    </players>
    <actions>
      <!-- Opening information -->
      <a id="6" gv0="220,100" gv1="180,200"/>
      <!-- Moves (seat attribute indicates which side made the move) -->
      <a id="1" seat="0" rt="5"  move="兵三进一"/>
      <a id="1" seat="1" rt="8"  move="卒七进一"/>
      ...
      <a id="1" seat="0" rt="130" move="马七进六"/>
      <a id="1" seat="1" rt="138" move="马三进四"/>
    </actions>
  </game>
</round>
```

Field meanings:

* `<round time="...">`: game start timestamp.
* `<player seat="0|1" id="..."/>`: players, seat=0 for red, seat=1 for black.
* `<a id="6" gv0="..." gv1="..."/>`: opening record with both players’ strength values.
* `<a id="1" seat="..." rt="..."/>`: one move, with `seat` indicating the side, and `rt` the accumulated time.


## 2. Pipeline Java Logic

Main logic in `flink-job/src/main/java/com/example/PipelineJob.java`:

1. **Read XML from Kafka** (`input-xml`).
2. **Parse XML** and extract:

   * `total_moves`: number of moves (`id="1"`).
   * `seat0_moves` / `seat1_moves`: moves for each player.
   * `duration`: max of all `rt` values.
   * `seat0_gv` / `seat1_gv`: players’ opening strength.
3. **Store to Redis**: one record per user per round, key = `user:<uid>:<round_start_ts>`.
4. **Publish to Kafka** (`user-tags`): output a JSON with both players’ features.


## 3. Execution Workflow

1. **Start infrastructure**

   ```bash
   docker compose up -d kafka redis flink-jobmanager flink-taskmanager ai-service
   ```

   Brings up Kafka, Redis, Flink, and mock AI service.

2. **Create topics**

   ```bash
   docker compose run --rm tools bash /scripts/create-topics.sh
   ```

   Ensures `input-xml` and `user-tags` exist.

3. **Build Flink job**

   ```bash
   docker compose run --rm maven mvn -q -f /workspace/flink-job/pom.xml -DskipTests clean package
   ```

   Produces `flink-job/target/flink-job-1.0-SNAPSHOT.jar`.

4. **Submit Flink job**

   ```bash
   ./submit_flink.sh
   ```

   Deploys the job to the Flink cluster.

5. **Produce XML**

   ```bash
   docker compose run --rm producer
   ```

   Pushes demo XML files to Kafka (`input-xml`).

6. **Consume results**

   ```bash
   docker compose run --rm consumer
   ```

   Reads parsed features from Kafka (`user-tags`).

7. **Check Redis**

   ```bash
   docker compose exec redis redis-cli hgetall user:alice:1736601234
   ```

---

## 4. Execution Results Explained

### Consumer output

```json
{"round_start_ts":1736601234,"duration":138,"total_moves":20,
 "seat0":{"user":"alice","seat":"0","gv":220,"moves":10},
 "seat1":{"user":"bob","seat":"1","gv":180,"moves":10}}
```

* **20 moves** in total, each player made 10.
* `duration=138` seconds (from max `rt`).
* `seat0_gv=220`, `seat1_gv=180`.

### Redis

```
127.0.0.1:6379> hgetall user:alice:1736601234
1) "seat"        2) "0"
3) "duration"    4) "138"
5) "oppo_moves"  6) "10"
7) "self_moves"  8) "10"
9) "total_moves" 10) "20"
11) "gv"         12) "220"
```

* Redis stores **per-user features per game**.
* Key format: `user:<uid>:<round_start_ts>`.

## 5. Project Structure

```
kafka-flink-ai-demo/
├─ docker-compose.yml
├─ submit_flink.sh
├─ scripts/
│   └─ create-topics.sh
├─ flink-job/
│   ├─ pom.xml
│   └─ src/main/java/com/example/PipelineJob.java
├─ producer/
│   ├─ Dockerfile
│   ├─ produce_xml.py
│   └─ samples/
│        └─ demo.xml
├─ consumer/
│   ├─ Dockerfile
│   └─ consume_tags.py
├─ ai-service/
│   ├─ Dockerfile
│   └─ app.py
```

## 6. Quick Start

```bash
# Start infra
docker compose up -d kafka redis flink-jobmanager flink-taskmanager ai-service

# Create topics
docker compose run --rm tools bash /scripts/create-topics.sh

# Build Flink job
docker compose run --rm maven mvn -q -f /workspace/flink-job/pom.xml -DskipTests clean package

# Submit job
./submit_flink.sh

# Produce XML
docker compose run --rm producer

# Consume results
docker compose run --rm consumer

# Check Redis
docker compose exec redis redis-cli keys '*'
docker compose exec redis redis-cli hgetall user:alice:1736601234
```