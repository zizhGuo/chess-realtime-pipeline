# README.md

[日本語はこちら](#日本語版)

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



# README.md

## 日本語版

以下は英語版 README の内容を直訳したものです。翻訳に誤りがある場合はご容赦ください。

# プロジェクトの目的

このプロジェクトは、チェスゲームのマッチメイキングおよび推薦システムのためのリアルタイム特徴量処理アーキテクチャを示します。

ゲームのプレイ記録は Kafka にバッファされ、Flink によって特徴量にパースされ、Redis に格納されることで、エンドツーエンドのパイプラインが完成します。実際のシステムでは、Redis は (ユーザー, 対局) ごとに直近10回分のゲームデータをキーとして保持します。別のパイプラインはユーザーがマッチメイキングを開始したときにトリガーされ、Flink が Redis からリアルタイム特徴量を取得し、T+1 のオフライン特徴量と結合して、AI 推論モデルへ送信します。

# Kafka-Flink-AI デモ

エンドツーエンドの **リアルタイムチェスゲーム処理デモ**。以下のようなストリーミングパイプラインの構築方法を示します：**Kafka → Flink (Java) → Redis → Kafka**。
簡易 XML 形式のチェスゲームログをパースし、特徴量を抽出、Redis に格納し、Kafka に JSON 結果を配信します。

## 1. デモ用 XML ルール

`producer/samples/demo.xml` に配置されています。このファイルは20手の簡易チェスゲームをシミュレートしています。

```xml
<round time="1736601234">
  <game>
    <players>
      <player seat="0" id="alice"/>
      <player seat="1" id="bob"/>
    </players>
    <actions>
      <!-- 布陣情報 -->
      <a id="6" gv0="220,100" gv1="180,200"/>
      <!-- 指し手（seat 属性はどちらの側が指したかを示す） -->
      <a id="1" seat="0" rt="5"  move="兵三進一"/>
      <a id="1" seat="1" rt="8"  move="卒七進一"/>
      ...
      <a id="1" seat="0" rt="130" move="馬七進六"/>
      <a id="1" seat="1" rt="138" move="馬三進四"/>
    </actions>
  </game>
</round>
```

フィールドの意味：

* `<round time="...">`：ゲーム開始時のタイムスタンプ
* `<player seat="0|1" id="..."/>`：プレイヤー情報、seat=0 は赤方、seat=1 は黒方
* `<a id="6" gv0="..." gv1="..."/>`：両プレイヤーの初期実力値（強さ）を表す布陣情報
* `<a id="1" seat="..." rt="..."/>`：1手の指し手、`seat` がどちら側か、`rt` が累積持ち時間を示す

## 2. パイプラインの Java ロジック

主なロジックは `flink-job/src/main/java/com/example/PipelineJob.java` に実装されています：

1. **Kafka から XML を読み込む**（トピック: `input-xml`）

2. **XML をパース**して以下の情報を抽出：

   * `total_moves`：指し手の総数（`id="1"` の数）
   * `seat0_moves` / `seat1_moves`：各プレイヤーの指し手
   * `duration`：全ての `rt` 値の最大値
   * `seat0_gv` / `seat1_gv`：両プレイヤーの布陣時の強さ

3. **Redis に保存**：1ユーザー1対局につき1レコード。キー形式は `user:<uid>:<round_start_ts>`。

4. **Kafka に配信**（トピック: `user-tags`）：両プレイヤーの特徴量を含む JSON を出力。

---

## 3. 実行ワークフロー

1. **インフラの起動**

   ```bash
   docker compose up -d kafka redis flink-jobmanager flink-taskmanager ai-service
   ```

   Kafka、Redis、Flink、およびモック AI サービスを起動します。

2. **Kafka トピックの作成**

   ```bash
   docker compose run --rm tools bash /scripts/create-topics.sh
   ```

   `input-xml` および `user-tags` トピックの存在を保証します。

3. **Flink ジョブのビルド**

   ```bash
   docker compose run --rm maven mvn -q -f /workspace/flink-job/pom.xml -DskipTests clean package
   ```

   `flink-job/target/flink-job-1.0-SNAPSHOT.jar` を生成します。

4. **Flink ジョブの送信**

   ```bash
   ./submit_flink.sh
   ```

   Flink クラスターにジョブをデプロイします。

5. **XML の送信**

   ```bash
   docker compose run --rm producer
   ```

   デモ用 XML ファイルを Kafka（`input-xml`）に送信します。

6. **結果の取得**

   ```bash
   docker compose run --rm consumer
   ```

   Kafka（`user-tags`）から解析済み特徴量を読み取ります。

7. **Redis の確認**

   ```bash
   docker compose exec redis redis-cli hgetall user:alice:1736601234
   ```

---

## 4. 実行結果の説明

### コンシューマ出力

```json
{"round_start_ts":1736601234,"duration":138,"total_moves":20,
 "seat0":{"user":"alice","seat":"0","gv":220,"moves":10},
 "seat1":{"user":"bob","seat":"1","gv":180,"moves":10}}
```

* **全体で 20 手**、各プレイヤーが 10 手ずつ指しています。
* `duration=138` 秒（最大 `rt` 値から計算）。
* `seat0_gv=220`、`seat1_gv=180`（開局時の強さ）。

---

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

* Redis は **ゲームごとのユーザー単位の特徴量** を保存します。
* キーの形式：`user:<uid>:<round_start_ts>`

---

## 5. プロジェクト構成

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

---

## 6. クイックスタート

```bash
# インフラを起動
docker compose up -d kafka redis flink-jobmanager flink-taskmanager ai-service

# トピック作成
docker compose run --rm tools bash /scripts/create-topics.sh

# Flink ジョブをビルド
docker compose run --rm maven mvn -q -f /workspace/flink-job/pom.xml -DskipTests clean package

# ジョブ送信
./submit_flink.sh

# XML を送信
docker compose run --rm producer

# 結果を取得
docker compose run --rm consumer

# Redis を確認
docker compose exec redis redis-cli keys '*'
docker compose exec redis redis-cli hgetall user:alice:1736601234
```