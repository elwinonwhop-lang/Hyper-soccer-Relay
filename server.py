import asyncio
from http import HTTPStatus
import json
import os
import random
import websockets

ROOMS = {}
MAX_ROOM_PLAYERS = 4
CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"


def new_code():
    while True:
        code = "".join(random.choices(CODE_CHARS, k=5))
        if code not in ROOMS:
            return code


def health_check(connection, request):
    if request.headers.get("Upgrade", "").lower() != "websocket":
        body = json.dumps({
            "service": "Hyper Soccer relay",
            "status": "online",
            "maxPlayersPerRoom": MAX_ROOM_PLAYERS,
            "rooms": len(ROOMS),
        })
        return connection.respond(HTTPStatus.OK, body + "\n")


async def send_json(ws, payload):
    try:
        await ws.send(json.dumps(payload, separators=(",", ":")))
    except Exception:
        pass


async def relay_to_host(room, payload):
    if room and room.get("host"):
        await send_json(room["host"], payload)


async def relay_to_guests(room, payload, target_cid=None):
    if not room:
        return
    for member, info in list(room["members"].items()):
        if member == room["host"]:
            continue
        if target_cid and info.get("cid") != target_cid:
            continue
        await send_json(member, payload)


async def detach(ws, state, notify=True):
    room = state.get("room")
    if not room:
        return
    state["room"] = None

    if ws == room.get("host"):
        if notify:
            await relay_to_guests(room, {"g": "HSOC", "v": 6, "t": "closed", "host": 1})
        ROOMS.pop(room["code"], None)
        room["members"].clear()
        return

    info = room["members"].pop(ws, None)
    cid = (info or {}).get("cid") or state.get("cid")
    if notify and cid:
        await relay_to_host(room, {"g": "HSOC", "v": 6, "t": "leave", "cid": cid})


async def handler(ws):
    state = {"room": None, "cid": None}
    try:
        async for raw in ws:
            try:
                message = json.loads(raw)
            except Exception:
                continue
            if not isinstance(message, dict):
                continue

            if message.get("relay") == "create":
                if state["room"]:
                    await detach(ws, state, notify=False)
                code = new_code()
                room = {"code": code, "host": ws, "members": {ws: {"cid": None}}}
                ROOMS[code] = room
                state["room"] = room
                await send_json(ws, {"relay": "created", "code": code})
                continue

            if message.get("relay") == "join":
                raw_code = str(message.get("code", "")).upper()
                code = "".join(c for c in raw_code if c in CODE_CHARS)
                room = ROOMS.get(code)
                if not room:
                    await send_json(ws, {"relay": "error", "msg": "Room not found. Check the party code."})
                    continue
                if state["room"] == room:
                    await send_json(ws, {"relay": "joined", "code": code})
                    continue
                if len(room["members"]) >= MAX_ROOM_PLAYERS:
                    await send_json(ws, {"relay": "error", "msg": "Room is full. A party can have up to 4 players."})
                    continue
                if state["room"]:
                    await detach(ws, state, notify=False)
                state["room"] = room
                room["members"][ws] = {"cid": state["cid"]}
                await send_json(ws, {"relay": "joined", "code": code})
                continue

            room = state.get("room")
            if not room or ws not in room["members"] or message.get("g") != "HSOC":
                continue

            if ws == room["host"]:
                target = str(message["to"]) if message.get("to") else None
                await relay_to_guests(room, message, target_cid=target)
            else:
                if message.get("cid"):
                    cid = str(message["cid"])[:64]
                    state["cid"] = cid
                    room["members"][ws]["cid"] = cid
                await relay_to_host(room, message)

    except websockets.ConnectionClosed:
        pass
    finally:
        await detach(ws, state, notify=True)


async def main():
    port = int(os.environ.get("PORT", 8765))
    async with websockets.serve(
        handler,
        "0.0.0.0",
        port,
        process_request=health_check,
        ping_interval=25,
        ping_timeout=20,
        max_size=64 * 1024,
    ):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())