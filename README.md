# Projeto Sistemas Distribuídos

**Nome:** Gustavo Atui

## Introdução
Sistema de chat distribuído com bots automatizados. O projeto é dividido em quatro partes:
- **Parte 1**: Login de usuários, criação e listagem de canais via padrão REQ/REP.
- **Parte 2**: Publicação de mensagens em canais via padrão Publisher/Subscriber (Pub/Sub) usando ZeroMQ.
- **Parte 3**: Implementação de relógios lógicos (Lamport), serviço de Referência, heartbeat e sincronização de relógio físico.
- **Parte 4**: Eleição de coordenador (Bully Algorithm), sincronização de relógio entre servidores (Berkeley Adaptado) e comunicação via Pub/Sub para coordenação.

## Arquitetura do Sistema

**1. Linguagens e Tecnologias:**
- **Cliente (Java)**: Build estático com Maven, integração nativa via Sockets TCP e JeroMQ para o socket SUB.
- **Servidor, Broker e Proxy (Python)**: Processamento de binários Protobuf via TCP, com PyZMQ para Pub/Sub e proxy XSUB/XPUB.
- **Referência (Python)**: Atua como registro central de servidores (Yellow Pages) e monitor de presença (Heartbeat).

**2. Serialização:**
- Comunicação 100% binária via **Protocol Buffers (Protobuf)** em todas as trocas (REQ/REP e Pub/Sub).

**3. Relógios Lógicos (Lamport):**
- Implementado em todos os processos para garantir a ordenação causal de eventos.
- **Regra de Envio**: Contador incrementado em +1 antes de cada envio.
- **Regra de Recebimento**: Contador local atualizado para `max(local, recebido)`.

**4. Eleição e Coordenação (Parte 4):**
- **Algoritmo de Bully**: Quando o coordenador atual falha ou é desconhecido, os servidores iniciam uma eleição baseada em seus Ranks.
- **Anúncio de Vitória**: O novo coordenador utiliza o padrão Pub/Sub (tópico `servers`) para notificar todos os outros servidores da rede.
- **Coordenador como Fonte de Tempo**: O líder eleito assume a responsabilidade de fornecer a hora correta para o cluster.

**5. Sincronização de Relógio (Berkeley Adaptado):**
- **Fluxo**: A cada 15 mensagens processadas, os servidores solicitam a hora ao coordenador (`REQ: relógio` -> `REP: hora correta`).
- **Ajuste**: Os seguidores calculam o desvio (offset) em relação ao tempo do coordenador para mitigar o *clock drift*.
- **Descentralização**: O serviço de Referência não fornece mais a hora, apenas mantém a lista de servidores ativos via heartbeat (`REP: OK`).

**6. Persistência:**
- Estado do sistema mantido em arquivos JSON (`logins.json`, `channels.json`, `messages.json`) isolados por volumes Docker específicos para cada servidor.

## Execução
Para subir todo o ambiente (Proxy, Referência, Broker, Servidores e Clientes/Bots):

```bash
docker compose up --build
```