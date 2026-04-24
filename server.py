import socket
import struct
import threading
import os
import time
import json
import zmq

import chat_pb2

# ── Configuration ────────────────────────────────────────────────────────────
DATA_DIR       = os.environ.get("DATA_DIR", "/app/data")
LOGINS_FILE    = os.path.join(DATA_DIR, "logins.json")
CHANNELS_FILE  = os.path.join(DATA_DIR, "channels.json")
MESSAGES_FILE  = os.path.join(DATA_DIR, "messages.json")
PUBSUB_PROXY   = os.environ.get("PUBSUB_PROXY",  "proxy_pubsub")
REF_HOST       = os.environ.get("REF_HOST",      "referencia")
REF_PORT       = int(os.environ.get("REF_PORT",  6000))
SERVER_NAME    = os.environ.get("SERVER_NAME",   "server")

# ── Lamport logical clock ────────────────────────────────────────────────────
lamport_clock      = 0
lamport_clock_lock = threading.Lock()

def lamport_send():
    """Increment Lamport clock before sending a message; return new value."""
    global lamport_clock
    with lamport_clock_lock:
        lamport_clock += 1
        return lamport_clock

def lamport_receive(received_counter: int):
    """Update Lamport clock on message receipt: max(local, received)."""
    global lamport_clock
    with lamport_clock_lock:
        lamport_clock = max(lamport_clock, received_counter)
        return lamport_clock

# ── Physical clock offset (ms) synced from the reference service ─────────────
clock_offset      = 0
clock_offset_lock = threading.Lock()

def get_synced_time_ms() -> int:
    """Return current time in milliseconds, adjusted by the synced offset."""
    with clock_offset_lock:
        return int(time.time() * 1000) + clock_offset

# ── Shared state ─────────────────────────────────────────────────────────────
logins       = []
channels     = set()
messages     = []
current_user = {}

# Counter of client messages received (for heartbeat trigger)
client_msg_count      = 0
client_msg_count_lock = threading.Lock()

zmq_context = zmq.Context()
pub_socket  = zmq_context.socket(zmq.PUB)

# ── ZMQ socket to the reference service (one per thread via thread-local) ─────
_thread_local = threading.local()

def get_ref_socket():
    """Return a per-thread ZMQ REQ socket connected to the reference service."""
    if not hasattr(_thread_local, "ref_socket"):
        ctx = zmq.Context.instance()
        sock = ctx.socket(zmq.REQ)
        sock.setsockopt(zmq.RCVTIMEO, 5000)   # 5 s receive timeout
        sock.setsockopt(zmq.LINGER,   0)
        sock.connect(f"tcp://{REF_HOST}:{REF_PORT}")
        _thread_local.ref_socket = sock
    return _thread_local.ref_socket

# ── Data persistence helpers ─────────────────────────────────────────────────
def load_data():
    global logins, channels, messages
    os.makedirs(DATA_DIR, exist_ok=True)
    if os.path.exists(LOGINS_FILE):
        with open(LOGINS_FILE, 'r') as f:
            logins = json.load(f)
    if os.path.exists(CHANNELS_FILE):
        with open(CHANNELS_FILE, 'r') as f:
            channels = set(json.load(f))
    if os.path.exists(MESSAGES_FILE):
        with open(MESSAGES_FILE, 'r') as f:
            messages = json.load(f)

def load_data_safe():
    try:
        load_data()
    except Exception as e:
        print(f"Erro ao carregar dados: {e}")

def save_logins():
    with open(LOGINS_FILE, 'w') as f:
        json.dump(logins, f, indent=4)

def save_channels():
    with open(CHANNELS_FILE, 'w') as f:
        json.dump(list(channels), f, indent=4)

def save_messages():
    with open(MESSAGES_FILE, 'w') as f:
        json.dump(messages, f, indent=4)

# ── Socket helpers ────────────────────────────────────────────────────────────
def recvall(sock, n):
    data = bytearray()
    while len(data) < n:
        packet = sock.recv(n - len(data))
        if not packet:
            return None
        data.extend(packet)
    return bytes(data)

# ── Reference service interactions ────────────────────────────────────────────
def register_with_reference():
    """Register this server with the reference service and obtain its rank."""
    for attempt in range(10):
        try:
            sock = get_ref_socket()
            lc   = lamport_send()
            print(f"[{SERVER_NAME}] Registrando na referencia... (Lamport={lc})")
            sock.send_string(f"REQ: {SERVER_NAME}")
            reply = sock.recv_string()
            # reply format: "REP: <rank>"
            rank = int(reply.split(":", 1)[1].strip())
            print(f"[{SERVER_NAME}] Rank recebido: {rank} (Lamport={lc})")
            return rank
        except Exception as e:
            print(f"[{SERVER_NAME}] Tentativa {attempt+1} de registro falhou: {e}")
            # Reset the socket so a fresh one is created next time
            if hasattr(_thread_local, "ref_socket"):
                try:
                    _thread_local.ref_socket.close()
                except Exception:
                    pass
                del _thread_local.ref_socket
            time.sleep(3)
    print(f"[{SERVER_NAME}] Nao foi possivel registrar na referencia.")
    return -1

def sync_clock_with_reference():
    """Ask the reference service for the current physical time and update offset."""
    global clock_offset
    try:
        sock = get_ref_socket()
        lc   = lamport_send()
        sock.send_string("REQ: time")
        reply     = sock.recv_string()           # "REP: <ms>"
        ref_time  = int(reply.split(":", 1)[1].strip())
        local_now = int(time.time() * 1000)
        with clock_offset_lock:
            clock_offset = ref_time - local_now
        print(
            f"[{SERVER_NAME}] Relogio sincronizado: offset={clock_offset}ms "
            f"(Lamport={lc})"
        )
    except Exception as e:
        print(f"[{SERVER_NAME}] Erro ao sincronizar relogio: {e}")

def send_heartbeat():
    """Send heartbeat to the reference service and synchronize physical clock."""
    try:
        sock = get_ref_socket()
        lc   = lamport_send()
        print(f"[{SERVER_NAME}] Enviando heartbeat (Lamport={lc})")
        sock.send_string(f"REQ: {SERVER_NAME}")
        reply = sock.recv_string()   # "REP: OK"
        print(f"[{SERVER_NAME}] Heartbeat: {reply}")
        # Take advantage of the round-trip to sync the physical clock
        sync_clock_with_reference()
    except Exception as e:
        print(f"[{SERVER_NAME}] Erro no heartbeat: {e}")
        if hasattr(_thread_local, "ref_socket"):
            try:
                _thread_local.ref_socket.close()
            except Exception:
                pass
            del _thread_local.ref_socket

# ── Client handler ────────────────────────────────────────────────────────────
def handle_client(conn, addr):
    global client_msg_count
    username_for_conn = None
    try:
        while True:
            raw_msglen = recvall(conn, 4)
            if not raw_msglen:
                break
            msglen = struct.unpack('>I', raw_msglen)[0]

            data = recvall(conn, msglen)
            if not data:
                break

            req = chat_pb2.Request()
            req.ParseFromString(data)

            # ── Lamport receive rule ───────────────────────────────────────────
            received_lc = req.lamport_clock
            new_lc      = lamport_receive(received_lc)
            print(
                f"[{addr[0]}:{addr[1]}] Lamport recv: "
                f"recv={received_lc} -> local={new_lc}"
            )

            # ── Count client messages and trigger heartbeat every 10 ───────────
            with client_msg_count_lock:
                client_msg_count += 1
                count_snapshot    = client_msg_count

            if count_snapshot % 10 == 0:
                hb_thread = threading.Thread(
                    target=send_heartbeat, daemon=True
                )
                hb_thread.start()

            # ── Build response ─────────────────────────────────────────────────
            res             = chat_pb2.Response()
            res.timestamp   = get_synced_time_ms()
            send_lc         = lamport_send()
            res.lamport_clock = send_lc

            if req.HasField('login'):
                username          = req.login.username
                username_for_conn = username
                print(f"[{addr[0]}:{addr[1]}] -> Login: '{username}'")
                logins.append({
                    "username":      username,
                    "timestamp":     req.timestamp,
                    "lamport_clock": received_lc
                })
                save_logins()
                res.login.success = True
                print(
                    f"[{addr[0]}:{addr[1]}] <- Autenticado "
                    f"(Lamport={send_lc})"
                )

            elif req.HasField('create_channel'):
                channel_name = req.create_channel.channel_name
                print(f"[{addr[0]}:{addr[1]}] -> Criar canal: '{channel_name}'")
                if channel_name in channels:
                    res.create_channel.success       = False
                    res.create_channel.error_message = (
                        f"Canal '{channel_name}' ja existe."
                    )
                    print(f"[{addr[0]}:{addr[1]}] <- Negado (ja existe)")
                else:
                    channels.add(channel_name)
                    save_channels()
                    res.create_channel.success = True
                    print(
                        f"[{addr[0]}:{addr[1]}] <- Canal criado "
                        f"(Lamport={send_lc})"
                    )

            elif req.HasField('list_channels'):
                print(f"[{addr[0]}:{addr[1]}] -> Listar canais")
                res.list_channels.channels.extend(list(channels))
                print(
                    f"[{addr[0]}:{addr[1]}] <- {len(channels)} canais enviados "
                    f"(Lamport={send_lc})"
                )

            elif req.HasField('publish'):
                channel_name = req.publish.channel_name
                message_text = req.publish.message
                sender       = username_for_conn if username_for_conn else "desconhecido"
                print(f"[{addr[0]}:{addr[1]}] -> Publicar em '{channel_name}': {message_text}")

                if channel_name not in channels:
                    res.publish.success       = False
                    res.publish.error_message = f"Canal '{channel_name}' nao existe."
                    print(f"[{addr[0]}:{addr[1]}] <- Erro: canal inexistente")
                else:
                    messages.append({
                        "channel":       channel_name,
                        "message":       message_text,
                        "sender":        sender,
                        "timestamp":     req.timestamp,
                        "lamport_clock": received_lc
                    })
                    save_messages()

                    pub_msg              = chat_pb2.PubSubMessage()
                    pub_msg.channel_name = channel_name
                    pub_msg.message      = message_text
                    pub_msg.timestamp    = req.timestamp
                    pub_msg.sender       = sender
                    pub_msg.lamport_clock = send_lc

                    topic   = channel_name.encode('utf-8')
                    payload = pub_msg.SerializeToString()
                    pub_socket.send_multipart([topic, payload])

                    res.publish.success = True
                    print(
                        f"[{addr[0]}:{addr[1]}] <- Publicado e distribuido "
                        f"(Lamport={send_lc})"
                    )

            out_data = res.SerializeToString()
            conn.sendall(struct.pack('>I', len(out_data)) + out_data)

    except Exception as e:
        print(f"[{addr}] Erro: {e}")
    finally:
        conn.close()

# ── Main ─────────────────────────────────────────────────────────────────────
def main():
    load_data_safe()

    # Connect PUB socket to the proxy
    pub_socket.connect(f"tcp://{PUBSUB_PROXY}:5557")
    time.sleep(1)
    print(f"[{SERVER_NAME}] PUB conectado ao proxy {PUBSUB_PROXY}:5557")

    # Register with the reference service (retry until successful)
    time.sleep(2)  # give the reference service time to start
    rank = register_with_reference()
    print(f"[{SERVER_NAME}] Rank: {rank}")

    # Initial clock sync
    sync_clock_with_reference()

    port   = 5000
    host   = '0.0.0.0'
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(5)
    print(f"[{SERVER_NAME}] TCP REQ/REP na porta {port}")

    while True:
        conn, addr = server.accept()
        threading.Thread(
            target=handle_client, args=(conn, addr), daemon=True
        ).start()

if __name__ == "__main__":
    main()
