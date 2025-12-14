#!/usr/bin/env python3
import socket
import json
import time
import traceback

# Configuration
HOST = "0.0.0.0"
PORT = 5000
MAX_PACKET = 4096
CLIENT_TIMEOUT = 10.0  # Seconds without ping/state to be considered disconnected
SOCKET_TIMEOUT = 1.0  # recvfrom timeout to allow for periodic cleanup

# rooms = { room_code: { "clients": { (ip,port): last_seen, ... }, "last_state": bytes, "source": (ip,port) } }
rooms = {}

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind((HOST, PORT))
sock.settimeout(SOCKET_TIMEOUT)

print(f"[UDP] Server running on {HOST}:{PORT}")


def now():
    return time.time()


def safe_sendto(payload_bytes, addr):
    try:
        sock.sendto(payload_bytes, addr)
    except Exception as e:
        print(f"[WARN] Error sending to {addr}: {e}")


def elect_new_source(room):
    """Elects a new source for the room from available clients."""
    data = rooms.get(room)
    if not data or not data["clients"]:
        if data:
            data["source"] = None
        return None

    candidate = max(data["clients"].items(), key=lambda kv: kv[1])[0]
    data["source"] = candidate

    role_msg = json.dumps({"type": "role", "role": "source"}).encode("utf-8")
    safe_sendto(role_msg, candidate)
    print(f"[ROLE] New source for room {room} -> {candidate}")

    if data.get("last_state"):
        safe_sendto(data["last_state"], candidate)
    return candidate


def cleanup_rooms():
    """Removes inactive clients and re-elects a source if the current one is gone."""
    to_delete_rooms = []
    for room, data in list(rooms.items()):
        # Remove timed-out clients
        for addr, last in list(data["clients"].items()):
            if now() - last > CLIENT_TIMEOUT:
                print(f"[TIMEOUT] {addr} removed from {room}")
                del data["clients"][addr]

        if not data["clients"]:
            print(f"[ROOM CLOSED] {room}")
            to_delete_rooms.append(room)
            continue

        # If the source is no longer a client, elect a new one
        source = data.get("source")
        if source and source not in data["clients"]:
            print(
                f"[SOURCE DEAD] previous source {source} for {room} gone -> electing new"
            )
            elect_new_source(room)

    for r in to_delete_rooms:
        del rooms[r]


while True:
    try:
        try:
            data_bytes, addr = sock.recvfrom(MAX_PACKET)
        except socket.timeout:
            cleanup_rooms()
            continue

        try:
            msg = json.loads(data_bytes.decode("utf-8"))
        except Exception:
            print(
                f"[WARN] Received non-json or malformed packet from {addr} (len={len(data_bytes)})"
            )
            continue

        mtype = msg.get("type")
        room = msg.get("room")

        if mtype == "join":
            if not room:
                print(f"[WARN] 'join' without room from {addr}")
                continue

            if room not in rooms:
                rooms[room] = {"clients": {}, "last_state": None, "source": None}
                print(f"[ROOM CREATED] {room}")

            rooms[room]["clients"][addr] = now()
            print(f"[JOIN] {addr} joined {room}")

            if rooms[room]["source"] is None:
                rooms[room]["source"] = addr
                safe_sendto(
                    json.dumps({"type": "role", "role": "source"}).encode("utf-8"), addr
                )
                print(f"[ROLE] {addr} assigned SOURCE for {room}")
            else:
                safe_sendto(
                    json.dumps({"type": "role", "role": "replica"}).encode("utf-8"),
                    addr,
                )
                if rooms[room]["last_state"] is not None:
                    safe_sendto(rooms[room]["last_state"], addr)
                    print(f"[SYNC] Sent last_state to {addr} for {room}")

            safe_sendto(json.dumps({"type": "join_ok"}).encode("utf-8"), addr)

        elif mtype == "ping":
            if room and room in rooms:
                rooms[room]["clients"][addr] = now()

        elif mtype == "state":
            if not room or room not in rooms:
                print(f"[WARN] 'state' for unknown room {room} from {addr}")
                continue

            rooms[room]["clients"][addr] = now()
            rooms[room]["last_state"] = data_bytes

            for peer in list(rooms[room]["clients"].keys()):
                if peer != addr:
                    safe_sendto(data_bytes, peer)

        elif mtype == "leave":
            if room and room in rooms and addr in rooms[room]["clients"]:
                del rooms[room]["clients"][addr]
                print(f"[LEAVE] {addr} left {room}")

                if rooms[room].get("source") == addr:
                    print(f"[SOURCE LEFT] {addr} was source for {room}, electing new")
                    elect_new_source(room)

                if not rooms[room]["clients"]:
                    del rooms[room]
                    print(f"[ROOM CLOSED] {room}")

        elif mtype == "role_request":
            if room in rooms:
                current_source = rooms[room].get("source")
                role = "source" if current_source == addr else "replica"
                safe_sendto(
                    json.dumps({"type": "role", "role": role}).encode("utf-8"), addr
                )

        else:
            print(f"[WARN] Unknown type '{mtype}' from {addr} -> {msg}")

        cleanup_rooms()

    except Exception as e:
        print(f"[ERROR] Exception in main loop: {e}")
        traceback.print_exc()
