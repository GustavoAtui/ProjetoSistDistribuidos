# Projeto Sistemas Distribuídos - Parte 3

**Nome:** Gustavo Atui

## Descrição
Este projeto implementa um sistema de chat distribuído com:
- **Relógios Lógicos (Lamport)** em todos os processos para ordenação de eventos.
- **Serviço de Referência** (Coordenador) para gerenciamento de ranks e listagem de servidores.
- **Heartbeat e Sincronização Física** para monitoramento de disponibilidade e ajuste de clock drift nos servidores.
- **Comunicação Pub/Sub** via ZeroMQ para distribuição de mensagens.
- **Protocol Buffers** para serialização binária eficiente.

## Componentes
1. **Cliente (Java)**: Interface do usuário/bot com relógio de Lamport.
2. **Servidor (Python)**: Lógica de chat, persistência e sincronização com a Referência.
3. **Referência (Python)**: Coordenador central do sistema.
4. **Broker/Proxy**: Infraestrutura de roteamento e Pub/Sub.

## Execução
Para iniciar todo o sistema:
```bash
docker compose up --build
```
