import socket
import struct
import threading
import os
import time
import json
import zmq

import chat_pb2

DATA_DIR       = os.environ.get("DATA_DIR", "/app/data")
LOGINS_FILE    = os.path.join(DATA_DIR, "logins.json")
CHANNELS_FILE  = os.path.join(DATA_DIR, "channels.json")
MESSAGES_FILE  = os.path.join(DATA_DIR, "messages.json")
PUBSUB_PROXY   = os.environ.get("PUBSUB_PROXY",  "proxy_pubsub")
REF_HOST       = os.environ.get("REF_HOST",      "referencia")
REF_PORT       = int(os.environ.get("REF_PORT",  6000))
SERVER_NAME    = os.environ.get("SERVER_NAME",   "server")

lamport_clock      = 0
lamport_clock_lock = threading.Lock()

def lamport_send():
    global lamport_clock
    with lamport_clock_lock:
        lamport_clock += 1
        return lamport_clock

def lamport_receive(received_counter: int):
    global lamport_clock
    with lamport_clock_lock:
        lamport_clock = max(lamport_clock, received_counter) + 1
        return lamport_clock

COORDINATOR        = None
coordinator_lock   = threading.Lock()
MY_RANK            = -1
INTERNAL_PORT      = 5001
is_electing        = False
election_lock      = threading.Lock()

clock_offset      = 0
clock_offset_lock = threading.Lock()

def get_synced_time_ms() -> int:
    with clock_offset_lock:
        return int(time.time() * 1000) + clock_offset

state_lock = threading.RLock()
logins     = []
channels   = set()
messages   = []

seen_messages      = set()
seen_messages_lock = threading.Lock()

client_msg_count      = 0
client_msg_count_lock = threading.Lock()

zmq_context = zmq.Context()
pub_socket  = zmq_context.socket(zmq.PUB)

_thread_local = threading.local()

def get_ref_socket():
    if not hasattr(_thread_local, "ref_socket"):
        ctx = zmq.Context.instance()
        sock = ctx.socket(zmq.REQ)
        sock.setsockopt(zmq.RCVTIMEO, 5000)
        sock.setsockopt(zmq.LINGER,   0)
        sock.connect(f"tcp://{REF_HOST}:{REF_PORT}")
        _thread_local.ref_socket = sock
    return _thread_local.ref_socket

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
    with seen_messages_lock:
        for m in messages:
            key = (m["channel"], m["sender"], m["timestamp"], m["lamport_clock"])
            seen_messages.add(key)

def load_data_safe():
    try:
        load_data()
    except Exception as e:
        print(f"[{SERVER_NAME}] Erro ao carregar dados: {e}")

def save_logins():
    with open(LOGINS_FILE, 'w') as f:
        json.dump(logins, f, indent=4)

def save_channels():
    with open(CHANNELS_FILE, 'w') as f:
        json.dump(list(channels), f, indent=4)

def save_messages():
    with open(MESSAGES_FILE, 'w') as f:
        json.dump(messages, f, indent=4)

def recvall(sock, n):
    data = bytearray()
    while len(data) < n:
        packet = sock.recv(n - len(data))
        if not packet:
            return None
        data.extend(packet)
    return bytes(data)

def register_with_reference():
    global MY_RANK
    for attempt in range(10):
        try:
            sock = get_ref_socket()
            lc   = lamport_send()
            print(f"[{SERVER_NAME}] Registrando na referencia... (Lamport={lc})")
            sock.send_string(f"REQ: {SERVER_NAME}")
            reply = sock.recv_string()
            MY_RANK = int(reply.split(":", 1)[1].strip())
            print(f"[{SERVER_NAME}] Rank recebido: {MY_RANK} (Lamport={lc})")
            return MY_RANK
        except Exception as e:
            print(f"[{SERVER_NAME}] Tentativa {attempt+1} de registro falhou: {e}")
            if hasattr(_thread_local, "ref_socket"):
                try:
                    _thread_local.ref_socket.close()
                except Exception:
                    pass
                del _thread_local.ref_socket
            time.sleep(3)
    print(f"[{SERVER_NAME}] Nao foi possivel registrar na referencia.")
    return -1

def send_heartbeat():
    try:
        sock = get_ref_socket()
        lc   = lamport_send()
        print(f"[{SERVER_NAME}] Enviando heartbeat (Lamport={lc})")
        sock.send_string(f"REQ: {SERVER_NAME}")
        reply = sock.recv_string()
        MY_RANK_update = int(reply.split(":", 1)[1].strip())
        global MY_RANK
        MY_RANK = MY_RANK_update
        print(f"[{SERVER_NAME}] Heartbeat: rank={MY_RANK}")
    except Exception as e:
        print(f"[{SERVER_NAME}] Erro no heartbeat: {e}")
        if hasattr(_thread_local, "ref_socket"):
            try:
                _thread_local.ref_socket.close()
            except Exception:
                pass
            del _thread_local.ref_socket

def start_election():
    global is_electing, COORDINATOR
    with election_lock:
        if is_electing:
            return
        is_electing = True

    print(f"[{SERVER_NAME}] Iniciando eleicao...")

    try:
        sock = get_ref_socket()
        sock.send_string("REQ: list")
        reply = sock.recv_string()
        servers_list = json.loads(reply.split(":", 1)[1].strip())
    except Exception as e:
        print(f"[{SERVER_NAME}] Erro ao obter lista de servidores para eleicao: {e}")
        with election_lock:
            is_electing = False
        return

    higher_servers = [s for s in servers_list if s["rank"] > MY_RANK]
    someone_higher_replied = False

    if higher_servers:
        for s in higher_servers:
            target = s["name"]
            try:
                ctx = zmq.Context.instance()
                req_sock = ctx.socket(zmq.REQ)
                req_sock.setsockopt(zmq.RCVTIMEO, 2000)
                req_sock.setsockopt(zmq.LINGER, 0)
                req_sock.connect(f"tcp://{target}:{INTERNAL_PORT}")

                req_sock.send_string("REQ: eleição")
                rep = req_sock.recv_string()
                if rep == "REP: OK":
                    someone_higher_replied = True
                    print(f"[{SERVER_NAME}] '{target}' respondeu OK na eleicao.")
                    req_sock.close()
                    break
                req_sock.close()
            except Exception:
                pass

    if not someone_higher_replied:
        print(f"[{SERVER_NAME}] Eu sou o novo coordenador!")
        with coordinator_lock:
            COORDINATOR = SERVER_NAME

        try:
            topic   = "servers".encode('utf-8')
            payload = SERVER_NAME.encode('utf-8')
            pub_socket.send_multipart([topic, payload])
        except Exception as e:
            print(f"[{SERVER_NAME}] Erro ao anunciar vitoria: {e}")

    with election_lock:
        is_electing = False

def sync_clock_with_coordinator():
    global clock_offset
    with coordinator_lock:
        coord = COORDINATOR

    if not coord:
        print(f"[{SERVER_NAME}] Sem coordenador. Iniciando eleicao...")
        threading.Thread(target=start_election, daemon=True).start()
        return

    if coord == SERVER_NAME:
        return

    try:
        ctx = zmq.Context.instance()
        req_sock = ctx.socket(zmq.REQ)
        req_sock.setsockopt(zmq.RCVTIMEO, 2000)
        req_sock.setsockopt(zmq.LINGER, 0)
        req_sock.connect(f"tcp://{coord}:{INTERNAL_PORT}")

        req_sock.send_string("REQ: relógio")
        reply    = req_sock.recv_string()
        ref_time = int(reply.split(":", 1)[1].strip())
        local_now = int(time.time() * 1000)

        with clock_offset_lock:
            clock_offset = ref_time - local_now
        print(f"[{SERVER_NAME}] Sincronizado com '{coord}': offset={clock_offset}ms")
        req_sock.close()
    except Exception as e:
        print(f"[{SERVER_NAME}] Falha na sincronizacao com '{coord}': {e}")
        threading.Thread(target=start_election, daemon=True).start()

def handle_internal_requests():
    context = zmq.Context()
    sock = context.socket(zmq.REP)
    sock.bind(f"tcp://0.0.0.0:{INTERNAL_PORT}")
    print(f"[{SERVER_NAME}] Escutando requisicoes internas na porta {INTERNAL_PORT}")

    while True:
        try:
            message = sock.recv_string()
            if message == "REQ: eleição":
                sock.send_string("REP: OK")
                threading.Thread(target=start_election, daemon=True).start()
            elif message == "REQ: relógio":
                sock.send_string(f"REP: {int(time.time() * 1000)}")
            else:
                sock.send_string("REP: ERROR")
        except Exception as e:
            print(f"[{SERVER_NAME}] Erro no socket interno: {e}")

def listen_for_coordinator():
    context = zmq.Context()
    sock = context.socket(zmq.SUB)
    sock.connect(f"tcp://{PUBSUB_PROXY}:5558")
    sock.setsockopt_string(zmq.SUBSCRIBE, "servers")
    print(f"[{SERVER_NAME}] Inscrito no topico 'servers' para eleicao")

    while True:
        try:
            topic, payload = sock.recv_multipart()
            new_coord = payload.decode('utf-8')
            global COORDINATOR
            with coordinator_lock:
                COORDINATOR = new_coord
            print(f"[{SERVER_NAME}] Novo coordenador reconhecido: {COORDINATOR}")
        except Exception as e:
            print(f"[{SERVER_NAME}] Erro ao receber PUB do coordenador: {e}")

SYNC_TOPIC = "sync"

def _gossip_message(msg_dict: dict):
    try:
        topic   = SYNC_TOPIC.encode('utf-8')
        payload = json.dumps({"type": "message", "data": msg_dict}).encode('utf-8')
        pub_socket.send_multipart([topic, payload])
    except Exception as e:
        print(f"[{SERVER_NAME}] Erro ao replicar mensagem via gossip: {e}")

def _gossip_channel(channel_name: str):
    try:
        topic   = SYNC_TOPIC.encode('utf-8')
        payload = json.dumps({"type": "channel", "data": channel_name}).encode('utf-8')
        pub_socket.send_multipart([topic, payload])
    except Exception as e:
        print(f"[{SERVER_NAME}] Erro ao replicar canal via gossip: {e}")

def listen_for_sync():
    context = zmq.Context()
    sock = context.socket(zmq.SUB)
    sock.connect(f"tcp://{PUBSUB_PROXY}:5558")
    sock.setsockopt_string(zmq.SUBSCRIBE, SYNC_TOPIC)
    print(f"[{SERVER_NAME}] Inscrito no topico '{SYNC_TOPIC}' para replicacao")

    while True:
        try:
            topic_bytes, payload_bytes = sock.recv_multipart()
            event = json.loads(payload_bytes.decode('utf-8'))

            if event["type"] == "message":
                msg = event["data"]
                key = (msg["channel"], msg["sender"],
                       msg["timestamp"], msg["lamport_clock"])

                with seen_messages_lock:
                    if key in seen_messages:
                        continue
                    seen_messages.add(key)

                with state_lock:
                    messages.append(msg)
                    save_messages()

                print(
                    f"[{SERVER_NAME}] [GOSSIP] Mensagem replicada: "
                    f"canal={msg['channel']} de={msg['sender']} "
                    f"lc={msg['lamport_clock']}"
                )

            elif event["type"] == "channel":
                channel_name = event["data"]
                with state_lock:
                    if channel_name not in channels:
                        channels.add(channel_name)
                        save_channels()
                        print(f"[{SERVER_NAME}] [GOSSIP] Canal replicado: '{channel_name}'")

        except Exception as e:
            print(f"[{SERVER_NAME}] Erro no listener de sync: {e}")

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

            received_lc = req.lamport_clock
            new_lc      = lamport_receive(received_lc)
            print(f"[{addr[0]}:{addr[1]}] Lamport recv: recv={received_lc} -> local={new_lc}")

            with client_msg_count_lock:
                client_msg_count += 1
                count_snapshot    = client_msg_count

            if count_snapshot % 10 == 0:
                threading.Thread(target=send_heartbeat, daemon=True).start()

            if count_snapshot % 15 == 0:
                threading.Thread(target=sync_clock_with_coordinator, daemon=True).start()

            res             = chat_pb2.Response()
            res.timestamp   = get_synced_time_ms()
            send_lc         = lamport_send()
            res.lamport_clock = send_lc

            if req.HasField('login'):
                username          = req.login.username
                username_for_conn = username
                print(f"[{addr[0]}:{addr[1]}] -> Login: '{username}'")
                with state_lock:
                    logins.append({
                        "username":      username,
                        "timestamp":     req.timestamp,
                        "lamport_clock": received_lc
                    })
                    save_logins()
                res.login.success = True
                print(f"[{addr[0]}:{addr[1]}] <- Autenticado (Lamport={send_lc})")

            elif req.HasField('create_channel'):
                channel_name = req.create_channel.channel_name
                print(f"[{addr[0]}:{addr[1]}] -> Criar canal: '{channel_name}'")
                with state_lock:
                    if channel_name in channels:
                        res.create_channel.success       = False
                        res.create_channel.error_message = f"Canal '{channel_name}' ja existe."
                        print(f"[{addr[0]}:{addr[1]}] <- Negado (ja existe)")
                    else:
                        channels.add(channel_name)
                        save_channels()
                        res.create_channel.success = True
                        print(f"[{addr[0]}:{addr[1]}] <- Canal criado (Lamport={send_lc})")
                        threading.Thread(target=_gossip_channel, args=(channel_name,), daemon=True).start()

            elif req.HasField('list_channels'):
                print(f"[{addr[0]}:{addr[1]}] -> Listar canais")
                with state_lock:
                    channel_list = list(channels)
                res.list_channels.channels.extend(channel_list)
                print(f"[{addr[0]}:{addr[1]}] <- {len(channel_list)} canais enviados (Lamport={send_lc})")

            elif req.HasField('publish'):
                channel_name = req.publish.channel_name
                message_text = req.publish.message
                sender       = username_for_conn if username_for_conn else "desconhecido"
                print(f"[{addr[0]}:{addr[1]}] -> Publicar em '{channel_name}': {message_text}")

                with state_lock:
                    channel_exists = channel_name in channels

                if not channel_exists:
                    res.publish.success       = False
                    res.publish.error_message = f"Canal '{channel_name}' nao existe."
                    print(f"[{addr[0]}:{addr[1]}] <- Erro: canal inexistente")
                else:
                    msg_dict = {
                        "channel":       channel_name,
                        "message":       message_text,
                        "sender":        sender,
                        "timestamp":     req.timestamp,
                        "lamport_clock": received_lc
                    }

                    key = (channel_name, sender, req.timestamp, received_lc)
                    with seen_messages_lock:
                        seen_messages.add(key)

                    with state_lock:
                        messages.append(msg_dict)
                        save_messages()

                    pub_msg               = chat_pb2.PubSubMessage()
                    pub_msg.channel_name  = channel_name
                    pub_msg.message       = message_text
                    pub_msg.timestamp     = req.timestamp
                    pub_msg.sender        = sender
                    pub_msg.lamport_clock = send_lc

                    pub_socket.send_multipart([channel_name.encode('utf-8'), pub_msg.SerializeToString()])

                    threading.Thread(target=_gossip_message, args=(msg_dict,), daemon=True).start()

                    res.publish.success = True
                    print(f"[{addr[0]}:{addr[1]}] <- Publicado, distribuido e replicado (Lamport={send_lc})")

            out_data = res.SerializeToString()
            conn.sendall(struct.pack('>I', len(out_data)) + out_data)

    except Exception as e:
        print(f"[{addr}] Erro: {e}")
    finally:
        conn.close()

def main():
    load_data_safe()

    pub_socket.connect(f"tcp://{PUBSUB_PROXY}:5557")
    time.sleep(1)
    print(f"[{SERVER_NAME}] PUB conectado ao proxy {PUBSUB_PROXY}:5557")

    time.sleep(2)
    rank = register_with_reference()
    print(f"[{SERVER_NAME}] Rank: {rank}")

    threading.Thread(target=handle_internal_requests, daemon=True).start()
    threading.Thread(target=listen_for_coordinator,   daemon=True).start()
    threading.Thread(target=listen_for_sync,          daemon=True).start()

    threading.Thread(target=sync_clock_with_coordinator, daemon=True).start()

    port   = 5000
    host   = '0.0.0.0'
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(5)
    print(f"[{SERVER_NAME}] TCP REQ/REP na porta {port}")

    while True:
        conn, addr = server.accept()
        threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()

if __name__ == "__main__":
    main()
