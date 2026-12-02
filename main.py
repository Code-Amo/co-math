"""
Serveur 1v1 pour « Dérive ⚡ Intègre ».

- 1 seule connexion WebSocket par joueur (pas de polling, pas de REST).
- Le serveur ne génère PAS les questions : il envoie une seed, et chaque
  client génère les mêmes questions localement.
- Messages échangés pendant une partie : 1 « start », quelques « p »
  (score, throttlé côté client), 1 « done » par joueur, 1 « r » (résultat).

Lancer :  uvicorn main:app --host 0.0.0.0 --port 8000
Le jeu (index.html) est servi depuis le dossier ./static
"""
import json
import random

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles

app = FastAPI()
rooms: dict[str, dict] = {}
ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"  # sans O/0/I/1
COUNTDOWN_MS = 4000


class Player:
    def __init__(self, ws: WebSocket):
        self.ws = ws
        self.score = 0
        self.done = False
        self.rematch = False


async def send(p: Player, **msg):
    try:
        await p.ws.send_text(json.dumps(msg, separators=(",", ":")))
    except Exception:
        pass


def clean_cfg(c) -> dict:
    c = c if isinstance(c, dict) else {}
    return {
        "mode": c.get("mode") if c.get("mode") in ("d", "i", "b") else "b",
        "level": c.get("level") if c.get("level") in (1, 2, 3) else 1,
        "dur": c.get("dur") if c.get("dur") in (30, 60, 90) else 60,
    }


def new_code() -> str:
    while True:
        code = "".join(random.choices(ALPHABET, k=4))
        if code not in rooms:
            return code


async def start_round(room: dict):
    seed = random.getrandbits(32)
    for p in room["players"]:
        p.score, p.done, p.rematch = 0, False, False
    for p in room["players"]:
        await send(p, t="start", seed=seed, cfg=room["cfg"], delay=COUNTDOWN_MS)


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    me = Player(ws)
    room = None
    try:
        while True:
            m = json.loads(await ws.receive_text())
            t = m.get("t")

            if t == "create" and room is None:
                code = new_code()
                room = rooms[code] = {"cfg": clean_cfg(m.get("cfg")), "players": [me], "code": code}
                await send(me, t="created", code=code)

            elif t == "join" and room is None:
                r = rooms.get(str(m.get("code", "")).upper())
                if not r or len(r["players"]) != 1:
                    await send(me, t="error", msg="Code invalide ou partie déjà complète")
                    continue
                room = r
                room["players"].append(me)
                await start_round(room)  # démarrage automatique : 0 message « go » en plus

            elif room and len(room["players"]) == 2:
                opp = next(p for p in room["players"] if p is not me)

                if t == "p":  # progression (le client la throttle)
                    me.score = int(m.get("s", 0))
                    await send(opp, t="p", s=me.score)

                elif t == "done" and not me.done:
                    me.done = True
                    me.score = int(m.get("s", 0))
                    if opp.done:
                        await send(me, t="r", me=me.score, opp=opp.score)
                        await send(opp, t="r", me=opp.score, opp=me.score)
                    else:
                        await send(opp, t="p", s=me.score, d=1)

                elif t == "rematch":
                    me.rematch = True
                    if opp.rematch:
                        await start_round(room)
                    else:
                        await send(opp, t="rm")

    except (WebSocketDisconnect, ValueError, TypeError):
        pass
    finally:
        if room:
            rooms.pop(room["code"], None)
            for p in room["players"]:
                if p is not me:
                    await send(p, t="left")


# Sert le jeu (même origine => pas de CORS, wss automatique derrière HTTPS)
app.mount("/", StaticFiles(directory="static", html=True), name="static")