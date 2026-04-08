import socket
import struct
import threading
import sys
import os
import time
import json

sys.path.append('/app/proto')
import chat_pb2

DATA_DIR = os.environ.get("DATA_DIR", "/app/data")
LOGINS_FILE = os.path.join(DATA_DIR, "logins.json")
CHANNELS_FILE = os.path.join(DATA_DIR, "channels.json")

logins = []
channels = set()

def load_data():
    global logins, channels
    os.makedirs(DATA_DIR, exist_ok=True)
    if os.path.exists(LOGINS_FILE):
        with open(LOGINS_FILE, 'r') as f:
            logins = json.load(f)
    if os.path.exists(CHANNELS_FILE):
        with open(CHANNELS_FILE, 'r') as f:
            channels = set(json.load(f))
            
def load_data_safe():
    try:
        load_data()
    except Exception as e:
        print(f"Error loading data: {e}")

def save_logins():
    with open(LOGINS_FILE, 'w') as f:
        json.dump(logins, f)

def save_channels():
    with open(CHANNELS_FILE, 'w') as f:
        json.dump(list(channels), f)

def recvall(sock, n):
    data = bytearray()
    while len(data) < n:
        packet = sock.recv(n - len(data))
        if not packet:
            return None
        data.extend(packet)
    return bytes(data)

def handle_client(conn, addr):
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
                print(f"[{addr}] Usuario: {username}")
                logins.append({"username": username, "timestamp": req.timestamp})
                save_logins()
                res.login.success = True
                print(f"[{addr}] login sucesso")
            
            elif req.HasField('create_channel'):
                channel_name = req.create_channel.channel_name
                print(f"[{addr}] Canal: {channel_name}")
                if channel_name in channels:
                    res.create_channel.success = False
                    res.create_channel.error_message = f"Canal '{channel_name}' ja existe."
                    print(f"[{addr}] erro (ja existe)")
                else:
                    channels.add(channel_name)
                    save_channels()
                    res.create_channel.success = True
                    print(f"[{addr}] sucesso")
                    
            elif req.HasField('list_channels'):
                res.list_channels.channels.extend(list(channels))
                print(f"[{addr}]lista de canais -> {list(channels)}")
            
            out_data = res.SerializeToString()
            conn.sendall(struct.pack('>I', len(out_data)) + out_data)

    except Exception as e:
        print(f"[{addr}] Error: {e}")
    finally:
        conn.close()
        print(f"[{addr}] Disconnected")

def main():
    load_data_safe()
    port = 5000
    host = '0.0.0.0'
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind((host, port))
    server.listen(5)
    print(f"Server listening on {host}:{port}")

    while True:
        conn, addr = server.accept()
        threading.Thread(target=handle_client, args=(conn, addr)).start()

if __name__ == "__main__":
    main()
