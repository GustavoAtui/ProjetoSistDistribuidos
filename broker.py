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
    except Exception as e:
        pass
    finally:
        src.close()
        dst.close()

def handle_client(client_socket, addr):
    server_addr = get_next_server()
    try:
        backend_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        backend_socket.connect(server_addr)
        
        client_to_backend = threading.Thread(target=forward, args=(client_socket, backend_socket))
        client_to_backend.daemon = True
        backend_to_client = threading.Thread(target=forward, args=(backend_socket, client_socket))
        backend_to_client.daemon = True
        
        client_to_backend.start()
        backend_to_client.start()
        
        client_to_backend.join()
        backend_to_client.join()
    except Exception as e:
        client_socket.close()

def main():
    port = int(os.environ.get("BROKER_PORT", 8000))
    host = '0.0.0.0'
    broker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    broker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    broker.bind((host, port))
    broker.listen(10)

    while True:
        conn, addr = broker.accept()
        threading.Thread(target=handle_client, args=(conn, addr)).start()

if __name__ == "__main__":
    main()
