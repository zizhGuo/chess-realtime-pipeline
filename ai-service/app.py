from fastapi import FastAPI
from pydantic import BaseModel
import random, time

app = FastAPI()

class FeatureReq(BaseModel):
    user_id: str
    features: dict

@app.post("/score")
def score(req: FeatureReq):
    base = sum(int(v) for v in req.features.values())
    noise = random.random()
    s = min(1.0, (base % 10) / 10.0 + noise * 0.1)
    tag = "high" if s > 0.6 else ("mid" if s > 0.3 else "low")
    return {"user_id": req.user_id, "score": s, "tag": tag, "ts": int(time.time() * 1000)}
