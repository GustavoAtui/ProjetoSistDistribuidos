# Projeto Sistemas Distribuídos 

## 1. Introdução e Visão Geral

Sistema de chat distribuído desenvolvido em Python (servidor/broker/infra) e Java (cliente). A arquitetura evolui em cinco partes progressivas, cada uma adicionando uma característica de sistemas distribuídos:

| Parte | Conceito |
|-------|----------|
| 1 | Comunicação REQ/REP via Protocol Buffers |
| 2 | Publisher/Subscriber com ZeroMQ |
| 3 | Relógio lógico de Lamport + serviço de Referência |
| 4 | Algoritmo de Bully + sincronização Berkeley adaptada |
| 5 | **Replicação de mensagens via Gossip Protocol** |

---

## 2. Arquitetura do Sistema

```
┌──────────┐    TCP      ┌──────────┐    TCP     ┌──────────┐
│ Cliente1 │────────────►│  Broker  │───────────►│ Server1  │
│  (Java)  │◄────────────│round-robin◄───────────│ (Python) │
└──────────┘             └──────────┘            └──────────┘
                                                      │  ▲
┌──────────┐    TCP      ┌──────────┐    TCP          │  │ ZMQ REQ/REP
│ Cliente2 │────────────►│  Broker  │───────────►┌──────────┐  interno
│  (Java)  │◄────────────│          │◄───────────│ Server2  │  (porta 5001)
└──────────┘             └──────────┘            │ (Python) │
                                                  └──────────┘
        Todos os componentes conectados via:
        ┌──────────────────────────────────────────────────────┐
        │         PubSub Proxy  (XSUB:5557 / XPUB:5558)       │
        │  Tópicos: <canal>, "servers" (eleição), "sync" (gossip) │
        └──────────────────────────────────────────────────────┘
        ┌──────────────────────────────────────────────────────┐
        │   Serviço de Referência (ZMQ REP :6000)              │
        │   - Registro de servidores com rank único            │
        │   - Heartbeat e remoção de inativos (timeout 60s)    │
        └──────────────────────────────────────────────────────┘
```

**Tecnologias:**

| Componente | Linguagem | Protocolo de Rede |
|------------|-----------|-------------------|
| Cliente | Java + JeroMQ | TCP (Protobuf) + ZMQ SUB |
| Servidor | Python + PyZMQ | TCP (Protobuf) + ZMQ PUB/SUB |
| Broker | Python | TCP (proxy transparente) |
| PubSub Proxy | Python + PyZMQ | ZMQ XSUB/XPUB |
| Referência | Python + PyZMQ | ZMQ REQ/REP |

**Serialização:** 100% [Protocol Buffers] para todas as trocas REQ/REP.

---

## 3. Parte 1 – REQ/REP: Login, Canais e Mensagens

O cliente se conecta ao Broker via TCP. O Broker encaminha de forma transparente (proxy de bytes) para um dos servidores. O servidor processa a requisição Protobuf e retorna a resposta framing `[4 bytes big-endian length][payload]`.

**Operações:**

| Mensagem Protobuf | Ação |
|-------------------|------|
| `LoginRequest` | Registra o usuário, persiste em `logins.json` |
| `CreateChannelRequest` | Cria canal se não existir, persiste em `channels.json` |
| `ListChannelsRequest` | Retorna a lista de canais conhecidos |
| `PublishRequest` | Armazena mensagem em `messages.json`, publica no tópico do canal |

---

## 4. Parte 2 – PubSub: Distribuição em Tempo Real

Um proxy ZMQ XSUB/XPUB centraliza a distribuição. Servidores publicam no XSUB (porta 5557); clientes assinam no XPUB (porta 5558). Cada mensagem publicada é entregue a todos os clientes inscritos no canal correspondente em tempo real.

---

## 5. Parte 3 – Relógios de Lamport, Referência e Heartbeat

### Relógio Lógico de Lamport

Garante a ordenação causal de eventos sem depender de relógio físico:

- **Regra de envio:** `LC = LC + 1` antes de cada mensagem enviada.
- **Regra de recebimento:** `LC = max(LC_local, LC_recebido) + 1`.

Implementado tanto no cliente Java (`AtomicLong` com CAS) quanto no servidor Python (lock explícito).

### Serviço de Referência (Yellow Pages)

- Recebe `REQ: <nome>` na primeira conexão e retorna `REP: <rank>` único e crescente.
- Conexões subsequentes do mesmo nome são tratadas como heartbeat → `REP: OK`.
- Thread de limpeza remove servidores sem heartbeat há mais de 60 segundos.

---

## 6. Parte 4 – Eleição de Coordenador e Sincronização de Relógio

### Algoritmo de Bully

Quando um servidor não conhece o coordenador (inicialização ou falha):

1. Consulta o Serviço de Referência: `REQ: list` → lista de `{name, rank}`.
2. Envia `REQ: eleição` (ZMQ REQ porta 5001) para todos os servidores com rank **maior**.
3. Se algum responder `REP: OK`, ele mesmo inicia sua própria eleição → o processo termina.
4. Se ninguém responder, este servidor se declara coordenador e publica `servers/<nome>` via PUB/SUB.

### Berkeley Adaptado

A cada 15 mensagens processadas o servidor não-coordenador:
1. Envia `REQ: relógio` ao coordenador (ZMQ REQ porta 5001).
2. Recebe a hora atual do coordenador em ms.
3. Calcula `offset = hora_coordenador − hora_local`.
4. Aplica o offset em `get_synced_time_ms()` sem alterar o relógio do SO.

---

## 7. Parte 5 – Replicação de Histórico (Gossip Protocol)

### Problema

O Broker distribui as conexões dos clientes em **round-robin** entre os servidores. Consequentemente cada servidor recebe apenas ~50% das mensagens. Se um cliente requisitar o histórico de um único servidor, receberá um histórico incompleto. Se um servidor cair, a sua fração do histórico é perdida.

### Método Escolhido: Protocolo Gossip (Epidemic Dissemination)

O **Gossip Protocol** (também chamado de protocolo epidêmico) é uma técnica de disseminação de informações inspirada na propagação de rumores. Na teoria, funciona assim:

1. Quando um nó recebe uma informação nova, ele a repassa para **k** nós aleatórios do cluster.
2. Esses nós, ao receberem a informação pela primeira vez, também repassam para outros k nós.
3. O processo continua até que todos os nós do sistema tenham recebido a informação.

**Propriedades garantidas pelo modelo:**
- **Eventual Consistency:** todos os nós convergem para o mesmo estado após algum tempo.
- **Alta resiliência:** não depende de um coordenador central; a falha de um nó não impede a disseminação.
- **Escalabilidade:** o tráfego cresce logaritmicamente com o número de nós.

### Como o Gossip Resolve o Problema do Projeto

| Situação sem replicação | Situação com Gossip |
|-------------------------|---------------------|
| Server1 tem mensagens ímpares (req 1, 3, 5…) | Server1 recebe as mensagens do Server2 via tópico `sync` |
| Server2 tem mensagens pares (req 2, 4, 6…) | Server2 recebe as mensagens do Server1 via tópico `sync` |
| Histórico fragmentado por servidor | **Ambos possuem 100% do histórico** |
| Falha de um servidor perde 50% do histórico | Nenhum dado é perdido (ambos têm cópia completa) |

### Implementação no Código

#### Adaptação do Modelo Teórico

O modelo clássico de Gossip usa **push aleatório para peers**. Como o projeto já possui um proxy PUB/SUB centralizado (XSUB/XPUB), a adaptação foi usar o **tópico reservado `"sync"`** como canal de gossip. Isso é equivalente a fazer push para **todos** os nós de uma vez, o que é seguro dado que o cluster tem apenas 2 servidores. A vantagem é que **nenhuma infraestrutura extra foi adicionada** — o proxy já existente passa a servir como *gossip bus*.

#### Tópico Reservado `sync`

```
PUB socket do Server1  ──► XSUB proxy :5557 ──► XPUB proxy :5558 ──► SUB socket do Server2
                                                                    ──► SUB socket do Server1 (ignorado por deduplicação)
```

#### Deduplicação (Idempotência)

Cada servidor mantém um set `seen_messages` com a chave:

```python
key = (channel, sender, timestamp, lamport_clock)
```

Antes de adicionar qualquer mensagem recebida via `sync`, o servidor verifica se a chave já existe. Isso:
- Evita loops infinitos (o próprio emissor também está inscrito no tópico `sync`).
- Garante que mensagens entregues mais de uma vez pelo proxy sejam ignoradas.

#### Fluxo Completo de uma Mensagem Publicada

```
Cliente ──TCP──► Broker ──TCP──► Server1
                                  │
                                  ├─ Armazena em messages[] + seen_messages
                                  ├─ Salva em messages.json
                                  ├─ Publica no tópico <canal> (clientes recebem)
                                  └─ Publica no tópico "sync"  (gossip)
                                              │
                                              ▼
                                         XSUB/XPUB Proxy
                                              │
                                              ▼
                                          Server2
                                           ├─ Verifica deduplicação (key NÃO está em seen_messages)
                                           ├─ Adiciona key a seen_messages
                                           ├─ Armazena em messages[]
                                           └─ Salva em messages.json
```

#### Replicação de Canais

O mesmo mecanismo é aplicado à criação de canais, usando `{"type": "channel", "data": "<nome>"}` no payload JSON do tópico `sync`. Assim ambos os servidores sempre têm a mesma lista de canais disponíveis, evitando erros de "canal não existe" quando o round-robin encaminha uma publicação para um servidor que não conhece o canal.

#### Mudanças Necessárias em Relação ao Modelo Teórico

| Aspecto | Modelo Clássico | Adaptação do Projeto |
|---------|-----------------|----------------------|
| Seleção de peers | k peers aleatórios | Broadcast via XSUB/XPUB (todos de uma vez) |
| Descoberta de peers | Tabela de peers atualizada periodicamente | Proxy centralizado já existente |
| Anti-entropia (pull) | Nós pedem estado completo periodicamente | Não necessário; push imediato cobre todos os casos |
| Convergência | Eventual (alguns rounds) | Imediata (1 hop via proxy) |

---

## 8. Como Compilar e Executar

### Pré-requisitos

- **Docker** ≥ 24 e **Docker Compose** ≥ 2.20 instalados.
- **Maven** ≥ 3.8 (apenas se quiser compilar o cliente Java fora do Docker).

### Execução com Docker Compose (recomendado)

```bash
# Na raiz do projeto
docker compose up --build
```

Este comando:
1. Compila o cliente Java via Maven (multi-stage no `Dockerfile_cliente`).
2. Gera o código Python a partir do `chat.proto` via `grpc_tools.protoc`.
3. Sobe todos os serviços na ordem correta: PubSubProxy → Referência → Servers → Broker → Clientes.

### Verificar os logs em tempo real

```bash
# Logs de todos os serviços
docker compose logs -f

# Logs apenas dos servidores
docker compose logs -f server1 server2

# Confirmar que o gossip está funcionando
docker compose logs -f server1 server2 | grep GOSSIP
```

### Verificar o histórico replicado

```bash
# Mensagens armazenadas no Server1
cat data/server1/messages.json | python3 -m json.tool | head -40

# Mensagens armazenadas no Server2
cat data/server2/messages.json | python3 -m json.tool | head -40
```

Após alguns segundos de operação, ambos os arquivos devem conter **as mesmas mensagens** (mesma contagem, mesmos `lamport_clock` e `timestamp`).

### Parar o ambiente

```bash
docker compose down
```


