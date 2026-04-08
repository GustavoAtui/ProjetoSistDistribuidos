import socket
import struct
import threading
import os
import time
import json
import zmq

import chat_pb2

DATA_DIR = os.environ.get("DATA_DIR", "/app/data")
LOGINS_FILE = os.path.join(DATA_DIR, "logins.json")
CHANNELS_FILE = os.path.join(DATA_DIR, "channels.json")
MESSAGES_FILE = os.path.join(DATA_DIR, "messages.json")
PUBSUB_PROXY = os.environ.get("PUBSUB_PROXY", "proxy_pubsub")

logins = []
channels = set()
messages = []
current_user = {}

zmq_context = zmq.Context()
pub_socket = zmq_context.socket(zmq.PUB)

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

def recvall(sock, n):
    data = bytearray()
    while len(data) < n:
        packet = sock.recv(n - len(data))
        if not packet:
            return None
        data.extend(packet)
    return bytes(data)

def handle_client(conn, addr):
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

            res = chat_pb2.Response()
            res.timestamp = int(time.time() * 1000)

            if req.HasField('login'):
                username = req.login.username
                username_for_conn = username
                print(f"[{addr[0]}:{addr[1]}] -> Login: '{username}'")
                logins.append({"username": username, "timestamp": req.timestamp})
                save_logins()
                res.login.success = True
                print(f"[{addr[0]}:{addr[1]}] <- Autenticado")

            elif req.HasField('create_channel'):
                channel_name = req.create_channel.channel_name
                print(f"[{addr[0]}:{addr[1]}] -> Criar canal: '{channel_name}'")
                if channel_name in channels:
                    res.create_channel.success = False
                    res.create_channel.error_message = f"Canal '{channel_name}' ja existe."
                    print(f"[{addr[0]}:{addr[1]}] <- Negado (ja existe)")
                else:
                    channels.add(channel_name)
                    save_channels()
                    res.create_channel.success = True
                    print(f"[{addr[0]}:{addr[1]}] <- Canal criado")

            elif req.HasField('list_channels'):
                print(f"[{addr[0]}:{addr[1]}] -> Listar canais")
                res.list_channels.channels.extend(list(channels))
                print(f"[{addr[0]}:{addr[1]}] <- {len(channels)} canais enviados")

            elif req.HasField('publish'):
                channel_name = req.publish.channel_name
                message_text = req.publish.message
                sender = username_for_conn if username_for_conn else "desconhecido"
                print(f"[{addr[0]}:{addr[1]}] -> Publicar em '{channel_name}': {message_text}")

                if channel_name not in channels:
                    res.publish.success = False
                    res.publish.error_message = f"Canal '{channel_name}' nao existe."
                    print(f"[{addr[0]}:{addr[1]}] <- Erro: canal inexistente")
                else:
                    messages.append({
                        "channel": channel_name,
                        "message": message_text,
                        "sender": sender,
                        "timestamp": req.timestamp
                    })
                    save_messages()

                    pub_msg = chat_pb2.PubSubMessage()
                    pub_msg.channel_name = channel_name
                    pub_msg.message = message_text
                    pub_msg.timestamp = req.timestamp
                    pub_msg.sender = sender
                    topic = channel_name.encode('utf-8')
                    payload = pub_msg.SerializeToString()
                    pub_socket.send_multipart([topic, payload])

                    res.publish.success = True
                    print(f"[{addr[0]}:{addr[1]}] <- Publicado e distribuido")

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
    print(f"[Servidor] PUB conectado ao proxy {PUBSUB_PROXY}:5557")

    port = 5000
    host = '0.0.0.0'
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(5)
    print(f"[Servidor] TCP REQ/REP na porta {port}")

    while True:
        conn, addr = server.accept()
        threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()

if __name__ == "__main__":
    main()
