import socket
import threading
import os

SERVERS = [
    (os.environ.get("SERVER1_HOST", "server1"), int(os.environ.get("SERVER1_PORT", 5000))),
    (os.environ.get("SERVER2_HOST", "server2"), int(os.environ.get("SERVER2_PORT", 5000)))
]

current_server = 0
lock = threading.Lock()

def get_next_server():
    global current_server
    with lock:
        server = SERVERS[current_server]
        current_server = (current_server + 1) % len(SERVERS)
        return server

def forward(src, dst):
    try:
        while True:
            data = src.recv(4096)
            if not data:
                break
            dst.sendall(data)
    except Exception:
        pass
    finally:
        try: src.close()
        except Exception: pass
        try: dst.close()
        except Exception: pass

def handle_client(client_socket, addr):
    backend_socket = None

    for _ in range(len(SERVERS)):
        server_addr = get_next_server()
        try:
            candidate = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            candidate.settimeout(2)
            candidate.connect(server_addr)
            candidate.settimeout(None)
            backend_socket = candidate
            print(f"[Broker] {addr} -> {server_addr}")
            break
        except Exception:
            try: candidate.close()
            except Exception: pass

    if backend_socket is None:
        print(f"[Broker] Nenhum servidor disponivel para {addr}")
        client_socket.close()
        return

    t1 = threading.Thread(target=forward, args=(client_socket, backend_socket), daemon=True)
    t2 = threading.Thread(target=forward, args=(backend_socket, client_socket), daemon=True)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

def main():
    port = int(os.environ.get("BROKER_PORT", 8000))
    host = '0.0.0.0'
    broker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    broker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    broker.bind((host, port))
    broker.listen(10)
    print(f"[Broker] Escutando em {host}:{port} com {len(SERVERS)} servidores")

    while True:
        conn, addr = broker.accept()
        threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()

if __name__ == "__main__":
    main()
