# Projeto Sistemas Distribuídos

**Nome:** Gustavo Atui

## Introdução
Sistema de chat distribuído com bots automatizados. O projeto é dividido em duas entregas:
- **Parte 1**: Login de usuários, criação e listagem de canais via padrão REQ/REP.
- **Parte 2**: Publicação de mensagens em canais via padrão Publisher/Subscriber (Pub/Sub) usando ZeroMQ.

## Escolhas Feitas

**1. Linguagens:**
- **Cliente (Java)**: Build estático com Maven, integração nativa via Sockets TCP e JeroMQ para o socket SUB.
- **Servidor, Broker e Proxy (Python)**: Leve para processar binários no TCP, com PyZMQ para o socket PUB e o proxy XSUB/XPUB.

**2. Serialização:**
- Comunicação 100% binária via **Protocol Buffers (Protobuf)** em todas as trocas (REQ/REP e Pub/Sub).
- Toda mensagem porta seu `timestamp` obrigatório (Epoch em milissegundos).

**3. Troca de Mensagens Pub/Sub:**
- O servidor publica mensagens no proxy via socket `zmq.PUB`, usando o nome do canal como tópico ZeroMQ.
- O proxy (`proxy_pubsub.py`) utiliza `zmq.XSUB` (porta 5557) e `zmq.XPUB` (porta 5558) com `zmq.proxy()` para rotear as mensagens entre publishers e subscribers.
- Os clientes se inscrevem nos canais via socket `zmq.SUB` em uma thread dedicada que escuta continuamente, separada do fluxo REQ/REP.

**4. Persistência:**
- `logins.json` — Registro de todos os logins com username e timestamp.
- `channels.json` — Lista de canais criados.
- `messages.json` — Histórico de todas as mensagens publicadas (canal, mensagem, remetente e timestamp).
- Cada servidor mantém seus dados isolados em `./data/server1` e `./data/server2`.

**5. Funcionamento dos Bots:**
- Ao conectar, o bot verifica se existem menos de 5 canais e cria um novo se necessário.
- Se inscrito em menos de 3 canais, se inscreve em mais um aleatoriamente.
- Entra em loop infinito: escolhe um canal aleatório e envia 10 mensagens aleatórias com intervalo de 1 segundo.

## Execução
```bash
docker compose up --build
```
