import zmq
import threading
import time
import json

REF_PORT = 6000
HEARTBEAT_TIMEOUT = 60

servers = {}
servers_lock = threading.Lock()
next_rank = 1


def remove_inactive_servers():
    while True:
        time.sleep(10)
        now = time.time()
        with servers_lock:
            inactive = [
                name
                for name, info in servers.items()
                if now - info["last_heartbeat"] > HEARTBEAT_TIMEOUT
            ]
            for name in inactive:
                print(f"[Referencia] Servidor '{name}' removido por inatividade (timeout={HEARTBEAT_TIMEOUT}s)")
                del servers[name]


def handle_requests(socket):
    global next_rank

    while True:
        message = socket.recv_string()
        print(f"[Referencia] Recebido: {message}")

        if message.strip() == "REQ: list":
            with servers_lock:
                server_list = [
                    {"name": name, "rank": info["rank"]}
                    for name, info in servers.items()
                ]
            reply = f"REP: {json.dumps(server_list)}"
            socket.send_string(reply)
            print(f"[Referencia] Enviado: {reply}")

        elif message.startswith("REQ:"):
            server_name = message[4:].strip()

            with servers_lock:
                if server_name not in servers:
                    rank = next_rank
                    next_rank += 1
                    servers[server_name] = {
                        "rank": rank,
                        "last_heartbeat": time.time(),
                    }
                    reply = f"REP: {rank}"
                    print(f"[Referencia] Servidor '{server_name}' registrado com rank {rank}")
                else:
                    servers[server_name]["last_heartbeat"] = time.time()
                    rank = servers[server_name]["rank"]
                    reply = f"REP: {rank}"
                    print(f"[Referencia] Heartbeat de '{server_name}' recebido (rank={rank})")

            socket.send_string(reply)
            print(f"[Referencia] Enviado: {reply}")

        else:
            reply = "REP: ERROR unknown command"
            socket.send_string(reply)
            print(f"[Referencia] Mensagem desconhecida, enviado: {reply}")


def main():
    print(f"[Referencia] Iniciando servico de referencia na porta {REF_PORT}")

    cleaner = threading.Thread(target=remove_inactive_servers, daemon=True)
    cleaner.start()

    context = zmq.Context()
    socket = context.socket(zmq.REP)
    socket.bind(f"tcp://0.0.0.0:{REF_PORT}")
    print(f"[Referencia] Aguardando conexoes em tcp://0.0.0.0:{REF_PORT}")

    handle_requests(socket)


if __name__ == "__main__":
    main()
