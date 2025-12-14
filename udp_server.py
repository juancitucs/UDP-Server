#!/usr/bin/env python3
import socket
import json
import time
import traceback

# ===============================
# CONFIG
# ===============================
HOST = "0.0.0.0"  # escucha en todas las interfaces
PORT = 5000  # puerto local (cambia si usas playit remote port)
MAX_PACKET = 4096
CLIENT_TIMEOUT = 10.0  # segundos sin recibir ping/state -> se considera desconectado
SOCKET_TIMEOUT = 1.0  # timeout de recvfrom para poder ejecutar cleanup periódicamente

# ===============================
# ESTRUCTURA DE SALAS
# ===============================
# rooms = {
#   room_code: {
#       "clients": { (ip,port): last_seen_timestamp, ... },
#       "last_state": bytes_or_None,
#       "source": (ip,port) or None
#   }
# }
rooms = {}

# ===============================
# SOCKET
# ===============================
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind((HOST, PORT))
sock.settimeout(SOCKET_TIMEOUT)

print(f"[UDP] Server running on {HOST}:{PORT}")


# ===============================
# HELPERS
# ===============================
def now():
    return time.time()


def safe_sendto(payload_bytes, addr):
    try:
        sock.sendto(payload_bytes, addr)
    except Exception as e:
        print(f"[WARN] Error sending to {addr}: {e}")


def elect_new_source(room):
    """Elige un nuevo source (primer cliente disponible) para la sala.
    Devuelve la dirección elegida o None."""
    data = rooms.get(room)
    if not data:
        return None

    clients = data["clients"]
    if not clients:
        data["source"] = None
        return None

    # Elige el cliente con el más reciente last_seen (o cualquiera)
    # Puedes cambiar la política (ej: cliente más antiguo)
    candidate = max(clients.items(), key=lambda kv: kv[1])[0]
    data["source"] = candidate

    # enviar role message al nuevo source
    role_msg = json.dumps({"type": "role", "role": "source"}).encode("utf-8")
    safe_sendto(role_msg, candidate)
    print(f"[ROLE] New source for room {room} -> {candidate}")
    # si hay last_state, enviarlo también para que el nuevo source tenga referencia
    if data.get("last_state"):
        safe_sendto(data["last_state"], candidate)
    return candidate


def cleanup_rooms():
    """Quita clientes inactivos y re-elige source si fue eliminado."""
    to_delete_rooms = []
    for room, data in list(rooms.items()):
        clients = data["clients"]
        # eliminar clientes caducados
        for addr, last in list(clients.items()):
            if now() - last > CLIENT_TIMEOUT:
                print(f"[TIMEOUT] {addr} removed from {room}")
                del clients[addr]

        # si no quedan clientes, borrar la sala
        if not clients:
            print(f"[ROOM CLOSED] {room}")
            to_delete_rooms.append(room)
            continue

        # si source ya no está en clients -> elegir nuevo source
        source = data.get("source")
        if source and source not in clients:
            print(
                f"[SOURCE DEAD] previous source {source} for {room} gone -> electing new"
            )
            elect_new_source(room)

    for r in to_delete_rooms:
        del rooms[r]


# ===============================
# MAIN LOOP
# ===============================
while True:
    try:
        try:
            data_bytes, addr = sock.recvfrom(MAX_PACKET)
        except socket.timeout:
            # periódicamente limpiamos
            cleanup_rooms()
            continue

        # parse JSON (silencioso si no es JSON)
        try:
            msg = json.loads(data_bytes.decode("utf-8"))
        except Exception:
            print(
                f"[WARN] Received non-json or malformed packet from {addr} (len={len(data_bytes)})"
            )
            continue

        mtype = msg.get("type")
        room = msg.get("room")

        # ---------------------------
        # JOIN
        # ---------------------------
        if mtype == "join":
            if not room:
                print(f"[WARN] join without room from {addr}")
                continue

            if room not in rooms:
                rooms[room] = {"clients": {}, "last_state": None, "source": None}
                print(f"[ROOM CREATED] {room}")

            rooms[room]["clients"][addr] = now()
            print(f"[JOIN] {addr} joined {room}")

            # Si no hay source, este primer joiner se convierte en source
            if rooms[room]["source"] is None:
                rooms[room]["source"] = addr
                # Avisar role
                safe_sendto(
                    json.dumps({"type": "role", "role": "source"}).encode("utf-8"), addr
                )
                print(f"[ROLE] {addr} assigned SOURCE for {room}")
            else:
                # avisar que es replica
                safe_sendto(
                    json.dumps({"type": "role", "role": "replica"}).encode("utf-8"),
                    addr,
                )
                # enviar last_state si existe (para sincronizar instantáneamente)
                if rooms[room]["last_state"] is not None:
                    safe_sendto(rooms[room]["last_state"], addr)
                    print(f"[SYNC] Sent last_state to {addr} for {room}")

            # ACK join_ok
            safe_sendto(json.dumps({"type": "join_ok"}).encode("utf-8"), addr)

        # ---------------------------
        # PING (heartbeat)
        # ---------------------------
        elif mtype == "ping":
            if not room:
                continue
            if room not in rooms:
                # opcional: auto-create room on ping
                rooms[room] = {"clients": {}, "last_state": None, "source": None}
            rooms[room]["clients"][addr] = now()
            # (no se envía respuesta necesaria)
            # print(f"[PING] {addr} in {room}")

        # ---------------------------
        # STATE (transform updates)
        # ---------------------------
        elif mtype == "state":
            if not room or room not in rooms:
                # si recibe state de una sala desconocida, ignorar o crear
                print(f"[WARN] state for unknown room {room} from {addr}")
                continue

            # actualizar last_seen
            rooms[room]["clients"][addr] = now()
            # guardar last_state (almacenamos los bytes exactos recibidos)
            rooms[room]["last_state"] = data_bytes
            # relaying: reenviar a todos los demás clientes de la sala
            for peer in list(rooms[room]["clients"].keys()):
                if peer != addr:
                    try:
                        sock.sendto(data_bytes, peer)
                    except Exception as e:
                        print(f"[WARN] Error relaying to {peer}: {e}")

        # ---------------------------
        # LEAVE
        # ---------------------------
        elif mtype == "leave":
            if room and room in rooms and addr in rooms[room]["clients"]:
                del rooms[room]["clients"][addr]
                print(f"[LEAVE] {addr} left {room}")
                # si se fue el source -> elegir nuevo
                if rooms[room].get("source") == addr:
                    print(f"[SOURCE LEFT] {addr} was source for {room}, electing new")
                    elect_new_source(room)
                if not rooms[room]["clients"]:
                    del rooms[room]
                    print(f"[ROOM CLOSED] {room}")

        # ---------------------------
        # ROLE REQUEST (opcional)
        # ---------------------------
        elif mtype == "role_request":
            # si un cliente pide ser source (no recomendado sin auth), lo podemos evaluar
            # por ahora simplemente respondemos con el role actual
            if room in rooms:
                cur = rooms[room].get("source")
                role = "source" if cur == addr else "replica"
                safe_sendto(
                    json.dumps({"type": "role", "role": role}).encode("utf-8"), addr
                )

        else:
            # tipo desconocido
            print(f"[WARN] Unknown type '{mtype}' from {addr} -> {msg}")

        # limpieza post-mensaje
        cleanup_rooms()

    except Exception as e:
        print("[ERROR] Exception in main loop:", e)
        traceback.print_exc()
