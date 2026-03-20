# Projeto Sistemas Distribuídos - Entrega 1

**Nome:** Gustavo Atui

## Introdução
Implementação da parte 1 de um sistema de chat distribuído. O ambiente virtualiza clientes automatizados que realizam login, listam e criam canais através de um Broker atuando como intermediário conectando aos servidores.

## Escolhas Feitas

**1. Linguagens:**
- **Cliente (Java)**: Facilidade em build estático com Maven e ótima integração nativa via Sockets.
- **Servidor e Broker (Python)**: Solução extremamente leve e rápida para processar binários no TCP e lidar simultaneamente com arquivos.

**2. Serialização:**
- Comunicação feita 100% em binário via **Protocol Buffers (Protobuf)**, resolvendo as trocas de rede baseadas em TCP com prefixos de tamanho.
- Toda requisição no `.proto` porta seu respectivo `timestamp` obrigatório de envio.

**3. Persistência:**
- Os dados são preservados assincronamente em instâncias limpas de tabelas **JSON** (`logins.json` e `channels.json`).
- Respeitando a regra fundamental, cada servidor físico possui sua montagem imutável nos diretórios não compatilhados `./data/server1` e `./data/server2/`.


