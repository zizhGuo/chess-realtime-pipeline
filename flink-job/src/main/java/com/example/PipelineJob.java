package com.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;

import redis.clients.jedis.Jedis;
import com.google.gson.Gson;
import com.google.gson.JsonObject;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.*;
import org.xml.sax.InputSource;

import java.io.StringReader;
import java.util.HashMap;
import java.util.Map;

public class PipelineJob {

    // 特征数据结构
    static class ParsedFeatures {
        String player0Id = "";
        String player1Id = "";
        int seat0Gv = -1;
        int seat1Gv = -1;
        int totalMoves = 0;
        int seat0Moves = 0;
        int seat1Moves = 0;
        int durationSec = -1;
        long startTs = -1L;
    }

    // 工具：安全解析 XML
    private static Document parseXmlDoc(String xml) throws Exception {
        DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
        dbf.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        DocumentBuilder db = dbf.newDocumentBuilder();
        return db.parse(new InputSource(new StringReader(xml)));
    }

    private static int firstInt(String s) {
        try {
            String[] parts = s.split(",");
            return Integer.parseInt(parts[0].trim());
        } catch (Exception e) { return -1; }
    }

    // 提取指标：总步数、双方步数、duration、棋力
    private static ParsedFeatures extract(String xml) {
        ParsedFeatures f = new ParsedFeatures();
        try {
            Document doc = parseXmlDoc(xml);
            Element round = (Element) doc.getElementsByTagName("round").item(0);
            if (round != null && round.hasAttribute("time")) {
                f.startTs = Long.parseLong(round.getAttribute("time"));
            }

            // 玩家
            NodeList pls = doc.getElementsByTagName("player");
            for (int i = 0; i < pls.getLength(); i++) {
                Element p = (Element) pls.item(i);
                if ("0".equals(p.getAttribute("seat"))) f.player0Id = p.getAttribute("id");
                if ("1".equals(p.getAttribute("seat"))) f.player1Id = p.getAttribute("id");
            }

            // actions
            NodeList as = doc.getElementsByTagName("a");
            int maxRt = -1;
            for (int i = 0; i < as.getLength(); i++) {
                Element a = (Element) as.item(i);
                if ("1".equals(a.getAttribute("id"))) {
                    f.totalMoves++;
                    String seat = a.getAttribute("seat");
                    if ("0".equals(seat)) f.seat0Moves++;
                    if ("1".equals(seat)) f.seat1Moves++;
                }
                if (a.hasAttribute("rt")) {
                    try {
                        maxRt = Math.max(maxRt, Integer.parseInt(a.getAttribute("rt")));
                    } catch (Exception ignore) {}
                }
                if ("6".equals(a.getAttribute("id"))) {
                    if (a.hasAttribute("gv0")) f.seat0Gv = firstInt(a.getAttribute("gv0"));
                    if (a.hasAttribute("gv1")) f.seat1Gv = firstInt(a.getAttribute("gv1"));
                }
            }
            f.durationSec = maxRt;
        } catch (Exception ignore) {}
        return f;
    }

    // Flink Map：解析 → 存 Redis → 输出 Kafka
    public static class FeatureAndTagMapper extends RichMapFunction<String, String> {
        private transient Jedis jedis;
        private transient Gson gson;

        @Override
        public void open(Configuration parameters) {
            this.jedis = new Jedis("redis", 6379);
            this.gson = new Gson();
        }

        @Override
        public String map(String xml) throws Exception {
            ParsedFeatures f = extract(xml);

            // Redis：每个用户一条
            if (!f.player0Id.isEmpty()) {
                String key0 = "user:" + f.player0Id + ":" + f.startTs;
                Map<String,String> m0 = new HashMap<>();
                m0.put("seat", "0");
                m0.put("gv", String.valueOf(f.seat0Gv));
                m0.put("total_moves", String.valueOf(f.totalMoves));
                m0.put("self_moves", String.valueOf(f.seat0Moves));
                m0.put("oppo_moves", String.valueOf(f.seat1Moves));
                m0.put("duration", String.valueOf(f.durationSec));
                jedis.hset(key0, m0);
            }
            if (!f.player1Id.isEmpty()) {
                String key1 = "user:" + f.player1Id + ":" + f.startTs;
                Map<String,String> m1 = new HashMap<>();
                m1.put("seat", "1");
                m1.put("gv", String.valueOf(f.seat1Gv));
                m1.put("total_moves", String.valueOf(f.totalMoves));
                m1.put("self_moves", String.valueOf(f.seat1Moves));
                m1.put("oppo_moves", String.valueOf(f.seat0Moves));
                m1.put("duration", String.valueOf(f.durationSec));
                jedis.hset(key1, m1);
            }

            // 输出 JSON 给 Kafka
            JsonObject out = new JsonObject();
            out.addProperty("round_start_ts", f.startTs);
            out.addProperty("duration", f.durationSec);
            out.addProperty("total_moves", f.totalMoves);

            JsonObject seat0 = new JsonObject();
            seat0.addProperty("user", f.player0Id);
            seat0.addProperty("seat", "0");
            seat0.addProperty("gv", f.seat0Gv);
            seat0.addProperty("moves", f.seat0Moves);

            JsonObject seat1 = new JsonObject();
            seat1.addProperty("user", f.player1Id);
            seat1.addProperty("seat", "1");
            seat1.addProperty("gv", f.seat1Gv);
            seat1.addProperty("moves", f.seat1Moves);

            out.add("seat0", seat0);
            out.add("seat1", seat1);

            return gson.toJson(out);
        }

        @Override
        public void close() {
            if (jedis != null) jedis.close();
        }
    }

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9092")
                .setTopics("input-xml")
                .setGroupId("flink-demo-g")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> xml = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source");

        DataStream<String> tagged = xml.map(new FeatureAndTagMapper());

        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers("kafka:9092")
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("user-tags")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();

        tagged.sinkTo(sink).name("kafka-sink");

        env.execute("Kafka-Flink-Redis Demo (with seat moves)");
    }
}
