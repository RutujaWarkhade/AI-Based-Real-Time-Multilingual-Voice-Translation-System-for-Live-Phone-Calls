import json
import re
import secrets
from pathlib import Path
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import edge_tts

load_dotenv()
from translator import LANGUAGES, translate  # noqa: E402

app = FastAPI(title="VoiceBridge")
rooms: dict[str, dict[str, dict]] = {}  # room -> {client_id: {"ws", "lang", "name"}}
FRONTEND = Path(__file__).parent.parent / "frontend"


@app.get("/api/languages")
def languages():
    return LANGUAGES


# --------------------------------------------------------------------------
# Contacts – temporary JSON database
# --------------------------------------------------------------------------
PHONE_RE = re.compile(r"^\d{10}$")
CONTACTS_FILE = Path(__file__).parent / "contacts.json"
DEFAULT_CONTACTS = [
    {"name": "Aarav Sharma",    "number": "9823014567", "lang": "hi"},
    {"name": "Sneha Patil",     "number": "9890123456", "lang": "mr"},
    {"name": "Rohan Deshmukh",  "number": "8087654321", "lang": "mr"},
    {"name": "Priya Verma",     "number": "7020345678", "lang": "hi"},
    {"name": "Riya Joshi",     "number": "9168452301", "lang": "en"},
    {"name": "Ananya Iyer",     "number": "9503217846", "lang": "en"},
    {"name": "Vikram Singh",    "number": "8830927415", "lang": "hi"},
    {"name": "Meera Kulkarni",  "number": "9764120358", "lang": "mr"},
    {"name": "Rahul Gaikwad",   "number": "7387465019", "lang": "mr"},
    {"name": "Neha Kapoor",     "number": "9921638047", "lang": "en"},
]


def save_contacts(items: list[dict]) -> None:
    CONTACTS_FILE.write_text(json.dumps(items, ensure_ascii=False, indent=2), encoding="utf-8")


def load_contacts() -> list[dict]:
    if not CONTACTS_FILE.exists():
        save_contacts(DEFAULT_CONTACTS)
    try:
        return json.loads(CONTACTS_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return list(DEFAULT_CONTACTS)


class ContactIn(BaseModel):
    name: str
    number: str
    lang: str = "en"


@app.get("/api/contacts")
def list_contacts():
    return load_contacts()


@app.post("/api/contacts", status_code=201)
def add_contact(c: ContactIn):
    name = c.name.strip()[:40]
    if not name:
        raise HTTPException(422, "Name is required.")
    if not PHONE_RE.match(c.number):
        raise HTTPException(422, "Phone number must be exactly 10 digits.")
    if c.lang not in LANGUAGES:
        raise HTTPException(422, "Unsupported language.")
    items = load_contacts()
    if any(x["number"] == c.number for x in items):
        raise HTTPException(409, "This number is already saved.")
    item = {"name": name, "number": c.number, "lang": c.lang}
    items.append(item)
    save_contacts(items)
    return item


@app.delete("/api/contacts/{number}")
def delete_contact(number: str):
    items = load_contacts()
    kept = [x for x in items if x["number"] != number]
    if len(kept) == len(items):
        raise HTTPException(404, "Contact not found.")
    save_contacts(kept)
    return {"ok": True}


# --------------------------------------------------------------------------
# Phone signaling – lets one number ring another, then both join a private room
# --------------------------------------------------------------------------
phones: dict[str, dict] = {}                # number -> {"ws","name","lang","busy"}
pending: dict[tuple[str, str], str] = {}    # (caller, callee) -> room (while ringing)


async def _send(ws: WebSocket, payload: dict):
    try:
        await ws.send_text(json.dumps(payload))
    except Exception:
        pass


async def broadcast_online():
    payload = {"type": "online", "numbers": list(phones),
               "busy": [n for n, p in phones.items() if p["busy"]]}
    for p in list(phones.values()):
        await _send(p["ws"], payload)


@app.websocket("/ring/{number}")
async def ring_endpoint(ws: WebSocket, number: str, name: str = "", lang: str = "en"):
    await ws.accept()
    if not PHONE_RE.match(number):
        await _send(ws, {"type": "error", "message": "Number must be exactly 10 digits."})
        await ws.close()
        return
    if lang not in LANGUAGES:
        lang = "en"
    old = phones.get(number)
    if old:  # same number signed in somewhere else -> newest wins
        await _send(old["ws"], {"type": "replaced"})
        try:
            await old["ws"].close()
        except Exception:
            pass
    me = {"ws": ws, "name": name.strip()[:30] or number, "lang": lang, "busy": False}
    phones[number] = me
    await broadcast_online()
    try:
        while True:
            try:
                msg = json.loads(await ws.receive_text())
            except ValueError:
                continue
            t, to = msg.get("type"), str(msg.get("to", ""))
            if t == "status":
                me["busy"] = bool(msg.get("busy"))
                await broadcast_online()
            elif t == "call":
                peer = phones.get(to)
                if not PHONE_RE.match(to) or to == number:
                    await _send(ws, {"type": "unavailable", "to": to, "reason": "invalid"})
                elif not peer:
                    await _send(ws, {"type": "unavailable", "to": to, "reason": "offline"})
                elif peer["busy"] or any(b == to for (_, b) in pending):
                    await _send(ws, {"type": "unavailable", "to": to, "reason": "busy"})
                else:
                    room = f"{number}-{to}-{secrets.token_hex(3)}"
                    pending[(number, to)] = room
                    await _send(peer["ws"], {"type": "incoming", "from": number, "name": me["name"],
                                             "lang": me["lang"], "room": room})
                    await _send(ws, {"type": "ringing", "to": to, "name": peer["name"], "lang": peer["lang"]})
            elif t == "accept":
                room = pending.pop((to, number), None)
                caller = phones.get(to)
                if room and caller:
                    await _send(caller["ws"], {"type": "accepted", "from": number, "room": room})
            elif t == "decline":
                pending.pop((to, number), None)
                caller = phones.get(to)
                if caller:
                    await _send(caller["ws"], {"type": "declined", "from": number,
                                               "reason": msg.get("reason", "declined")})
            elif t == "cancel":
                pending.pop((number, to), None)
                callee = phones.get(to)
                if callee:
                    await _send(callee["ws"], {"type": "cancelled", "from": number})
    except WebSocketDisconnect:
        pass
    finally:
        if phones.get(number) is me:
            phones.pop(number, None)
            for (a, b) in list(pending):
                if a == number:
                    pending.pop((a, b), None)
                    peer = phones.get(b)
                    if peer:
                        await _send(peer["ws"], {"type": "cancelled", "from": number})
                elif b == number:
                    pending.pop((a, b), None)
                    peer = phones.get(a)
                    if peer:
                        await _send(peer["ws"], {"type": "declined", "from": number, "reason": "busy"})
            await broadcast_online()


# --------------------------------------------------------------------------
# Translation rooms (unchanged logic)
# --------------------------------------------------------------------------
async def broadcast_presence(room: str):
    peers = [{"name": c["name"], "lang": c["lang"]} for c in rooms.get(room, {}).values()]
    for c in rooms.get(room, {}).values():
        await c["ws"].send_text(json.dumps({"type": "presence", "peers": peers}))


@app.websocket("/ws/{room}/{name}")
async def ws_endpoint(ws: WebSocket, room: str, name: str, lang: str = "en"):
    await ws.accept()
    if lang not in LANGUAGES:
        lang = "en"
    members = rooms.setdefault(room, {})
    if len(members) >= 2:  # v1 = one-to-one calls
        await ws.send_text(json.dumps({"type": "error", "message": "Room is full (2 people max)."}))
        await ws.close()
        return
    cid = f"{name}-{id(ws)}"
    members[cid] = {"ws": ws, "lang": lang, "name": name}
    await broadcast_presence(room)
    try:
        while True:
            msg = json.loads(await ws.receive_text())
            if msg.get("type") == "speech":
                text, final = msg.get("text", ""), bool(msg.get("final"))
                if not final:
                    continue  # only translate finished phrases
                for pid, peer in list(members.items()):
                    if pid == cid:
                        continue
                    translated = await translate(text, lang, peer["lang"])
                    if not translated:
                        await ws.send_text(json.dumps({
                            "type": "notice",
                            "message": "Translation service is busy. Please wait a minute and try again."}))
                        continue
                    await peer["ws"].send_text(json.dumps({
                        "type": "translation", "from": name, "original": text,
                        "translated": translated, "final": final,
                        "src_lang": lang, "tgt_lang": peer["lang"],
                    }))
    except WebSocketDisconnect:
        pass
    finally:
        members.pop(cid, None)
        if members:
            await broadcast_presence(room)
        else:
            rooms.pop(room, None)


VOICES = {"en": "en-IN-NeerjaNeural", "hi": "hi-IN-SwaraNeural", "mr": "mr-IN-AarohiNeural"}


@app.get("/api/tts")
async def tts(text: str, lang: str = "en"):
    comm = edge_tts.Communicate(text, VOICES.get(lang, VOICES["en"]))
    audio = b""
    async for chunk in comm.stream():
        if chunk["type"] == "audio":
            audio += chunk["data"]
    return Response(audio, media_type="audio/mpeg")


@app.get("/")
def index():
    return FileResponse(FRONTEND / "index.html", headers={"Cache-Control": "no-store"})


app.mount("/static", StaticFiles(directory=FRONTEND), name="static")