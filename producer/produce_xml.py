import os
import glob
import time
from confluent_kafka import Producer

brokers = os.environ.get("KAFKA_BROKERS", "kafka:9092")
topic = "input-xml"
p = Producer({"bootstrap.servers": brokers})

SAMPLES_DIR = os.environ.get("XML_SAMPLES_DIR", "./samples")

print("SAMPLES_DIR:", SAMPLES_DIR)

def send_text(text: str):
    p.produce(topic, text.encode("utf-8"))

def send_samples_dir():
    files = sorted(glob.glob(os.path.join(SAMPLES_DIR, "*.xml"))) + \
            sorted(glob.glob(os.path.join(SAMPLES_DIR, "*.txt")))
    if not files:
        print("No XML samples found, falling back to synthetic messages.")
        return False
    for fp in files:
        with open(fp, "r", encoding="utf-8", errors="ignore") as f:
            text = f.read()
        print(f"Produced: {os.path.basename(fp)} ({len(text)} bytes)")
        send_text(text)
        time.sleep(0.3)
    return True

if __name__ == "__main__":
    print("SAMPLES_DIR:", SAMPLES_DIR)
    if not send_samples_dir():
        # fallback：仍然可以发一点玩具 XML（保底）
        tmpl = '<round time="{ts}"><games count="1"><game><actions count="2">' \
               '<a id="6" gv0="200,..." gv1="180,..."/>' \
               '<a id="1" rt="12" at="1" o="兵三进一"/>' \
               '</actions><results type="0" count="2"><result seat="0" score="0"/><result seat="1" score="0"/></results>' \
               '</game></games></round>'
        for _ in range(5):
            xml = tmpl.format(ts=int(time.time()))
            send_text(xml)
            time.sleep(0.2)
    p.flush()
    print("Done producing.")
