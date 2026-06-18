from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Query
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from redis.cluster import RedisCluster
import asyncio
import json
import time
import random
import uuid

# ─── Conexão com o Redis Cluster ───
rc = RedisCluster(host="127.0.0.1", port=6381, decode_responses=True)

# ─── App FastAPI ───
app = FastAPI(title="RedisArena", description="Placar em Tempo Real com Redis Cluster")

# ─── Nomes das Chaves Redis ───
LEADERBOARD_KEY   = "leaderboard"
PLAYER_PREFIX     = "player:"
ACTIVITY_STREAM   = "activity:{stream}"
RATE_LIMIT_PREFIX = "rate:"
UNIQUE_PLAYERS    = "unique:{players}"
HISTORY_PREFIX    = "history:"

# ─── Gerenciador de WebSocket ───
class ConnectionManager:
    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast(self, data: dict):
        for ws in list(self.active):
            try:
                await ws.send_json(data)
            except Exception:
                self.disconnect(ws)

manager = ConnectionManager()

# ─── Rotas ───

@app.get("/")
async def root():
    return FileResponse("frontend/index.html")


@app.post("/api/players")
async def create_player(name: str = Query(...), avatar: str = Query("\U0001F3AE")):
    player_id = uuid.uuid4().hex[:8]
    now = time.strftime("%Y-%m-%d %H:%M:%S")

    rc.hset(f"{PLAYER_PREFIX}{player_id}", mapping={
        "id": player_id,
        "name": name,
        "avatar": avatar,
        "score": 0,
        "badges": "",
        "last_points": "",
        "created_at": now,
    })

    rc.zadd(LEADERBOARD_KEY, {player_id: 0})
    rc.pfadd(UNIQUE_PLAYERS, player_id)

    rc.xadd(ACTIVITY_STREAM, {
        "type": "join",
        "player_id": player_id,
        "message": f"\U0001F195 {name} entrou na arena!",
        "ts": now,
    }, maxlen=100)

    await manager.broadcast({"event": "player_joined", "player_id": player_id, "name": name})

    return {"id": player_id, "name": name, "avatar": avatar, "score": 0}


@app.post("/api/players/{player_id}/score")
async def update_score(player_id: str, points: int = Query(...)):
    if not rc.hexists(f"{PLAYER_PREFIX}{player_id}", "id"):
        raise HTTPException(status_code=404, detail="Jogador não encontrado")

    # Rate limiting — máx 10 atualizações por 60 segundos
    rate_key = f"{RATE_LIMIT_PREFIX}{player_id}"
    current = rc.get(rate_key)
    if current and int(current) >= 10:
        raise HTTPException(status_code=429, detail="Limite de requisições atingido. Aguarde um momento.")
    if current is None:
        rc.set(rate_key, 1, ex=60)
    else:
        rc.incr(rate_key)

    rc.hset(f"{PLAYER_PREFIX}{player_id}", "last_points", points)

    new_score = rc.zincrby(LEADERBOARD_KEY, points, player_id)
    new_score = int(new_score)
    rc.hset(f"{PLAYER_PREFIX}{player_id}", "score", new_score)

    name = rc.hget(f"{PLAYER_PREFIX}{player_id}", "name")

    # Conquistas (mantido no backend — Hash)
    badges = ""
    if new_score >= 5000:
        badges = "\U0001F48E Diamante"
    elif new_score >= 1000:
        badges = "\U0001F947 Ouro"
    elif new_score >= 500:
        badges = "\U0001F948 Prata"
    elif new_score >= 100:
        badges = "\U0001F949 Bronze"
    rc.hset(f"{PLAYER_PREFIX}{player_id}", "badges", badges)

    now = time.strftime("%Y-%m-%d %H:%M:%S")
    history_entry = json.dumps({"points": points, "total": new_score, "time": now})
    rc.lpush(f"{HISTORY_PREFIX}{player_id}", history_entry)
    rc.ltrim(f"{HISTORY_PREFIX}{player_id}", 0, 49)

    if points >= 0:
        msg = f"\U0001F4C8 {name} ganhou +{points} pontos! Agora tem {new_score} no total."
    else:
        msg = f"\U0001F4C9 {name} perdeu {points} pontos! Agora tem {new_score} no total."

    rc.xadd(ACTIVITY_STREAM, {
        "type": "score_up" if points >= 0 else "score_down",
        "player_id": player_id,
        "message": msg,
        "ts": now,
    }, maxlen=100)

    await manager.broadcast({"event": "score_updated", "player_id": player_id, "points": points, "new_score": new_score})

    return {"player_id": player_id, "new_score": new_score, "badges": badges}


@app.get("/api/leaderboard")
async def get_leaderboard(top: int = Query(20)):
    entries = rc.zrevrange(LEADERBOARD_KEY, 0, top - 1, withscores=True)
    result = []
    for rank, (pid, score) in enumerate(entries, 1):
        info = rc.hgetall(f"{PLAYER_PREFIX}{pid}")
        result.append({
            "rank": rank,
            "id": pid,
            "name": info.get("name", "???"),
            "avatar": info.get("avatar", "\U0001F3AE"),
            "score": int(score),
            "badges": info.get("badges", ""),
            "last_points": info.get("last_points", ""),
        })
    return result


@app.get("/api/players/{player_id}")
async def get_player(player_id: str):
    info = rc.hgetall(f"{PLAYER_PREFIX}{player_id}")
    if not info:
        raise HTTPException(status_code=404, detail="Jogador não encontrado")
    rank = rc.zrevrank(LEADERBOARD_KEY, player_id)
    history_raw = rc.lrange(f"{HISTORY_PREFIX}{player_id}", 0, 49)
    history = [json.loads(h) for h in history_raw]
    return {**info, "rank": (rank + 1) if rank is not None else None, "history": history}


@app.get("/api/activity")
async def get_activity(count: int = Query(20)):
    entries = rc.xrevrange(ACTIVITY_STREAM, count=count)
    result = []
    for entry_id, fields in entries:
        result.append({
            "id": entry_id,
            "type": fields.get("type", ""),
            "message": fields.get("message", ""),
            "ts": fields.get("ts", ""),
        })
    return result


@app.get("/api/stats")
async def get_stats():
    unique = rc.pfcount(UNIQUE_PLAYERS)
    total = rc.zcard(LEADERBOARD_KEY)
    top_player_data = rc.zrevrange(LEADERBOARD_KEY, 0, 0, withscores=True)
    top_name, top_score = "\u2014", 0
    if top_player_data:
        pid, score = top_player_data[0]
        top_name = rc.hget(f"{PLAYER_PREFIX}{pid}", "name") or "???"
        top_score = int(score)
    return {"unique_players": unique, "total_players": total, "top_player": top_name, "top_score": top_score}


@app.post("/api/simulate")
async def simulate():
    # Se tiver menos de 2 jogadores, cria os 10 jogadores demo
    if rc.zcard(LEADERBOARD_KEY) < 2:
        demos = [
            "Arthur", "David", "Elton", "Enderson", "Hudson",
            "Jefferson", "Jennifer", "João", "Jonathan", "Júlia",
        ]
        for dname in demos:
            pid = uuid.uuid4().hex[:8]
            now = time.strftime("%Y-%m-%d %H:%M:%S")
            rc.hset(f"{PLAYER_PREFIX}{pid}", mapping={
                "id": pid, "name": dname, "avatar": "\U0001F3AE",
                "score": 0, "badges": "", "last_points": "", "created_at": now,
            })
            rc.zadd(LEADERBOARD_KEY, {pid: 0})
            rc.pfadd(UNIQUE_PLAYERS, pid)
            rc.xadd(ACTIVITY_STREAM, {
                "type": "join", "player_id": pid,
                "message": f"\U0001F195 {dname} entrou na arena!", "ts": now,
            }, maxlen=100)

    # SÓ 1 atualização por chamada
    all_players = rc.zrange(LEADERBOARD_KEY, 0, -1)
    pid = random.choice(all_players)
    pts = random.choice([10, 20, 25, 50, -10, 15, 30, 100, 5, -5])

    rc.hset(f"{PLAYER_PREFIX}{pid}", "last_points", pts)

    new_score = rc.zincrby(LEADERBOARD_KEY, pts, pid)
    new_score = int(new_score)
    rc.hset(f"{PLAYER_PREFIX}{pid}", "score", new_score)
    name = rc.hget(f"{PLAYER_PREFIX}{pid}", "name") or "???"

    badges = ""
    if new_score >= 5000:
        badges = "\U0001F48E Diamante"
    elif new_score >= 1000:
        badges = "\U0001F947 Ouro"
    elif new_score >= 500:
        badges = "\U0001F948 Prata"
    elif new_score >= 100:
        badges = "\U0001F949 Bronze"
    rc.hset(f"{PLAYER_PREFIX}{pid}", "badges", badges)

    now = time.strftime("%Y-%m-%d %H:%M:%S")

    if pts >= 0:
        msg = f"\U0001F4C8 {name} ganhou +{pts} pontos! Agora tem {new_score} no total."
    else:
        msg = f"\U0001F4C9 {name} perdeu {pts} pontos! Agora tem {new_score} no total."

    rc.xadd(ACTIVITY_STREAM, {
        "type": "score_up" if pts >= 0 else "score_down",
        "player_id": pid,
        "message": msg,
        "ts": now,
    }, maxlen=100)

    history_entry = json.dumps({"points": pts, "total": new_score, "time": now})
    rc.lpush(f"{HISTORY_PREFIX}{pid}", history_entry)
    rc.ltrim(f"{HISTORY_PREFIX}{pid}", 0, 49)

    await manager.broadcast({"event": "score_updated", "player_id": pid, "points": pts, "new_score": new_score})
    sign = "+" if pts >= 0 else ""
    return {"message": f"{name} recebeu {sign}{pts} pts!", "new_score": new_score}


@app.post("/api/reset")
async def reset_scores():
    all_players = rc.zrange(LEADERBOARD_KEY, 0, -1)

    for pid in all_players:
        rc.zadd(LEADERBOARD_KEY, {pid: 0})
        rc.hset(f"{PLAYER_PREFIX}{pid}", mapping={
            "score": 0,
            "badges": "",
            "last_points": "",
        })
        rc.delete(f"{HISTORY_PREFIX}{pid}")

    rc.delete(ACTIVITY_STREAM)

    now = time.strftime("%Y-%m-%d %H:%M:%S")
    rc.xadd(ACTIVITY_STREAM, {
        "type": "reset",
        "player_id": "",
        "message": "\U0001F504 Placar zerado! Todos voltaram para 0 pontos.",
        "ts": now,
    }, maxlen=100)

    await manager.broadcast({"event": "reset"})

    return {"message": "Placar zerado com sucesso!", "players_reset": len(all_players)}


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            data = await ws.receive_text()
            if data == "ping":
                await ws.send_text("pong")
    except WebSocketDisconnect:
        manager.disconnect(ws)


app.mount("/static", StaticFiles(directory="frontend"), name="static")
