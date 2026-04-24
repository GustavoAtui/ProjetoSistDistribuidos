import zmq
import threading
import time
import json

# Port for the reference service (REQ/REP pattern with ZMQ)
REF_PORT = 6000

# How many seconds without a heartbeat before a server is considered inactive
HEARTBEAT_TIMEOUT = 60  # seconds

# Shared state: {server_name: {"rank": int, "last_heartbeat": float}}
servers = {}
servers_lock = threading.Lock()
next_rank = 1


def remove_inactive_servers():
    """Background thread: periodically removes servers that missed heartbeats."""
    while True:
        time.sleep(10)  # check every 10 seconds
        now = time.time()
        with servers_lock:
            inactive = [
                name
                for name, info in servers.items()
                if now - info["last_heartbeat"] > HEARTBEAT_TIMEOUT
            ]
            for name in inactive:
                print(
                    f"[Referencia] Servidor '{name}' removido por inatividade "
                    f"(timeout={HEARTBEAT_TIMEOUT}s)"
                )
                del servers[name]


def handle_requests(socket):
    """Main loop: handle incoming REQ messages and send REP replies."""
    global next_rank

    while True:
        message = socket.recv_string()
        print(f"[Referencia] Recebido: {message}")

        # ── REQ: list ──────────────────────────────────────────────────────────
        if message.strip() == "REQ: list":
            with servers_lock:
                server_list = [
                    {"name": name, "rank": info["rank"]}
                    for name, info in servers.items()
                ]
            reply = f"REP: {json.dumps(server_list)}"
            socket.send_string(reply)
            print(f"[Referencia] Enviado: {reply}")

        # ── REQ: time ──────────────────────────────────────────────────────────
        elif message.strip() == "REQ: time":
            current_time = int(time.time() * 1000)  # milliseconds
            reply = f"REP: {current_time}"
            socket.send_string(reply)
            print(f"[Referencia] Tempo enviado: {current_time}")

        # ── REQ: <server_name>  (register OR heartbeat) ────────────────────────
        elif message.startswith("REQ:"):
            server_name = message[4:].strip()

            with servers_lock:
                if server_name not in servers:
                    # New server — assign a rank
                    rank = next_rank
                    next_rank += 1
                    servers[server_name] = {
                        "rank": rank,
                        "last_heartbeat": time.time(),
                    }
                    reply = f"REP: {rank}"
                    print(
                        f"[Referencia] Servidor '{server_name}' registrado com rank {rank}"
                    )
                else:
                    # Existing server — heartbeat: refresh timestamp, send OK
                    servers[server_name]["last_heartbeat"] = time.time()
                    reply = "REP: OK"
                    print(
                        f"[Referencia] Heartbeat de '{server_name}' recebido"
                    )

            socket.send_string(reply)
            print(f"[Referencia] Enviado: {reply}")

        # ── Unknown message ────────────────────────────────────────────────────
        else:
            reply = "REP: ERROR unknown command"
            socket.send_string(reply)
            print(f"[Referencia] Mensagem desconhecida, enviado: {reply}")


def main():
    print(f"[Referencia] Iniciando servico de referencia na porta {REF_PORT}")

    # Background thread to remove inactive servers
    cleaner = threading.Thread(target=remove_inactive_servers, daemon=True)
    cleaner.start()

    context = zmq.Context()
    socket = context.socket(zmq.REP)
    socket.bind(f"tcp://0.0.0.0:{REF_PORT}")
    print(f"[Referencia] Aguardando conexoes em tcp://0.0.0.0:{REF_PORT}")

    handle_requests(socket)


if __name__ == "__main__":
    main()
