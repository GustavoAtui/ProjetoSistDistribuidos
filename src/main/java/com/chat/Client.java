package com.chat;

import com.chat.grpc.ChatProto;
import java.io.*;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

public class Client {

    private static final String[] RANDOM_MESSAGES = {
        "Ola, tudo bem?",
        "Alguem?",
        "Boa noite",
        "Vamos jogar?",
        "Mensagem de teste",
        "ZeroMQ funcionando",
        "PubSub ativo",
        "Teste",
        "Mensagem",
        "Round-robin no broker"
    };

    private static volatile boolean running = true;

    private static final AtomicLong lamportClock = new AtomicLong(0);

    private static long lamportSend() {
        return lamportClock.incrementAndGet();
    }

    private static long lamportReceive(long received) {
        long updated;
        while (true) {
            long current = lamportClock.get();
            updated = Math.max(current, received);
            if (lamportClock.compareAndSet(current, updated)) {
                break;
            }
        }
        return updated;
    }

    public static void main(String[] args) {
        String serverAddress = System.getenv("SERVER_HOST");
        if (serverAddress == null) serverAddress = "localhost";

        String portEnv = System.getenv("SERVER_PORT");
        int serverPort = (portEnv != null) ? Integer.parseInt(portEnv) : 5000;

        String pubsubProxy = System.getenv("PUBSUB_PROXY");
        if (pubsubProxy == null) pubsubProxy = "proxy_pubsub";

        String clientName = System.getenv("CLIENT_NAME");
        if (clientName == null) clientName = "Bot_" + new Random().nextInt(1000);

        final String finalClientName  = clientName;
        final String finalServer      = serverAddress;
        final int    finalPort        = serverPort;
        final String finalPubsubProxy = pubsubProxy;

        try {
            Thread.sleep(8000);

            org.zeromq.ZContext zmqContext = new org.zeromq.ZContext();
            org.zeromq.ZMQ.Socket subSocket = zmqContext.createSocket(org.zeromq.SocketType.SUB);
            subSocket.connect("tcp://" + finalPubsubProxy + ":5558");

            Set<String> subscribedTopics = Collections.synchronizedSet(new HashSet<>());

            Thread subThread = new Thread(() -> {
                while (running) {
                    try {
                        byte[] topicBytes = subSocket.recv(0);
                        byte[] payload    = subSocket.recv(0);
                        if (topicBytes != null && payload != null) {
                            ChatProto.PubSubMessage msg = ChatProto.PubSubMessage.parseFrom(payload);
                            long receivedLc = msg.getLamportClock();
                            long updatedLc  = lamportReceive(receivedLc);
                            long recvTimestamp = System.currentTimeMillis();
                            System.out.println("[SUB] Canal: " + msg.getChannelName()
                                    + " | De: "        + msg.getSender()
                                    + " | Msg: "       + msg.getMessage()
                                    + " | Enviado: "   + msg.getTimestamp()
                                    + " | Recebido: "  + recvTimestamp
                                    + " | Lamport recv=" + receivedLc
                                    + " local="        + updatedLc);
                        }
                    } catch (Exception e) {
                        if (running) {
                            System.out.println("[SUB] Erro: " + e.getMessage());
                        }
                    }
                }
            });
            subThread.setDaemon(true);
            subThread.start();

            Random rand = new Random();

            // Reconnection loop: if the connection drops, reconnect after 3 seconds
            while (true) {
                Socket socket = null;
                try {
                    System.out.println("\n=== " + finalClientName + " conectando a " + finalServer + ":" + finalPort + " ===");
                    socket = new Socket(finalServer, finalPort);
                    DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                    DataInputStream  in  = new DataInputStream(socket.getInputStream());

                    System.out.println("=== " + finalClientName + " conectado ===");

                    // Login
                    long lc = lamportSend();
                    ChatProto.Request reqLogin = ChatProto.Request.newBuilder()
                            .setTimestamp(System.currentTimeMillis())
                            .setLamportClock(lc)
                            .setLogin(ChatProto.LoginRequest.newBuilder().setUsername(finalClientName).build())
                            .build();
                    System.out.println("-> Login: " + finalClientName + " (Lamport=" + lc + ")");
                    sendRequest(reqLogin, out);

                    ChatProto.Response resLogin = receiveResponse(in);
                    if (resLogin != null && resLogin.hasLogin()) {
                        long updatedLc = lamportReceive(resLogin.getLamportClock());
                        if (resLogin.getLogin().getSuccess()) {
                            System.out.println("<- Autenticado (Timestamp: " + resLogin.getTimestamp()
                                    + " | Lamport recv=" + resLogin.getLamportClock()
                                    + " local=" + updatedLc + ")");
                        } else {
                            System.out.println("<- Falha: " + resLogin.getLogin().getErrorMessage());
                        }
                    }

                    Thread.sleep(1000);

                    // List channels
                    lc = lamportSend();
                    ChatProto.Request reqList = ChatProto.Request.newBuilder()
                            .setTimestamp(System.currentTimeMillis())
                            .setLamportClock(lc)
                            .setListChannels(ChatProto.ListChannelsRequest.newBuilder().build())
                            .build();
                    System.out.println("\n-> Listando canais... (Lamport=" + lc + ")");
                    sendRequest(reqList, out);

                    ChatProto.Response resList = receiveResponse(in);
                    List<String> availableChannels = new ArrayList<>();
                    if (resList != null && resList.hasListChannels()) {
                        long updatedLc = lamportReceive(resList.getLamportClock());
                        availableChannels = new ArrayList<>(resList.getListChannels().getChannelsList());
                        System.out.println("<- Canais: " + availableChannels
                                + " (Lamport recv=" + resList.getLamportClock()
                                + " local=" + updatedLc + ")");
                    }

                    // Create channel if needed
                    if (availableChannels.size() < 5) {
                        String newChannel = "Canal_" + finalClientName;
                        lc = lamportSend();
                        ChatProto.Request reqCreate = ChatProto.Request.newBuilder()
                                .setTimestamp(System.currentTimeMillis())
                                .setLamportClock(lc)
                                .setCreateChannel(ChatProto.CreateChannelRequest.newBuilder()
                                        .setChannelName(newChannel).build())
                                .build();
                        System.out.println("-> Criando canal: " + newChannel + " (Lamport=" + lc + ")");
                        sendRequest(reqCreate, out);

                        ChatProto.Response resCreate = receiveResponse(in);
                        if (resCreate != null && resCreate.hasCreateChannel()) {
                            long updatedLc = lamportReceive(resCreate.getLamportClock());
                            if (resCreate.getCreateChannel().getSuccess()) {
                                System.out.println("<- Canal criado (Lamport recv="
                                        + resCreate.getLamportClock() + " local=" + updatedLc + ")");
                                availableChannels.add(newChannel);
                            } else {
                                System.out.println("<- " + resCreate.getCreateChannel().getErrorMessage());
                            }
                        }
                    }

                    Thread.sleep(500);

                    // Refresh channel list
                    lc = lamportSend();
                    ChatProto.Request reqList2 = ChatProto.Request.newBuilder()
                            .setTimestamp(System.currentTimeMillis())
                            .setLamportClock(lc)
                            .setListChannels(ChatProto.ListChannelsRequest.newBuilder().build())
                            .build();
                    sendRequest(reqList2, out);
                    ChatProto.Response resList2 = receiveResponse(in);
                    if (resList2 != null && resList2.hasListChannels()) {
                        lamportReceive(resList2.getLamportClock());
                        availableChannels = new ArrayList<>(resList2.getListChannels().getChannelsList());
                    }

                    // Subscribe to channels
                    while (subscribedTopics.size() < 3 && !availableChannels.isEmpty()) {
                        String topic = availableChannels.get(rand.nextInt(availableChannels.size()));
                        if (!subscribedTopics.contains(topic)) {
                            subSocket.subscribe(topic.getBytes());
                            subscribedTopics.add(topic);
                            System.out.println("[SUB] Inscrito no canal: " + topic);
                        }
                    }

                    if (subscribedTopics.isEmpty() && !availableChannels.isEmpty()) {
                        String topic = availableChannels.get(0);
                        subSocket.subscribe(topic.getBytes());
                        subscribedTopics.add(topic);
                        System.out.println("[SUB] Inscrito no canal: " + topic);
                    }

                    Thread.sleep(1000);

                    // Main publish loop
                    System.out.println("\n=== Iniciando loop de publicacao ===");
                    while (true) {
                        if (availableChannels.isEmpty()) {
                            Thread.sleep(5000);
                            continue;
                        }

                        String targetChannel = availableChannels.get(rand.nextInt(availableChannels.size()));

                        for (int i = 0; i < 10; i++) {
                            String msgText = RANDOM_MESSAGES[rand.nextInt(RANDOM_MESSAGES.length)];
                            lc = lamportSend();
                            ChatProto.Request reqPub = ChatProto.Request.newBuilder()
                                    .setTimestamp(System.currentTimeMillis())
                                    .setLamportClock(lc)
                                    .setPublish(ChatProto.PublishRequest.newBuilder()
                                            .setChannelName(targetChannel)
                                            .setMessage(msgText).build())
                                    .build();
                            sendRequest(reqPub, out);

                            ChatProto.Response resPub = receiveResponse(in);
                            if (resPub != null && resPub.hasPublish()) {
                                long updatedLc = lamportReceive(resPub.getLamportClock());
                                if (resPub.getPublish().getSuccess()) {
                                    System.out.println("[PUB] " + finalClientName + " -> " + targetChannel
                                            + ": " + msgText
                                            + " (Lamport send=" + lc
                                            + " recv=" + resPub.getLamportClock()
                                            + " local=" + updatedLc + ")");
                                } else {
                                    System.out.println("[PUB] Erro: " + resPub.getPublish().getErrorMessage());
                                }
                            }
                            Thread.sleep(1000);
                        }

                        Thread.sleep(2000);
                    }

                } catch (IOException e) {
                    System.out.println("[" + finalClientName + "] Conexao perdida: " + e.getMessage());
                    System.out.println("[" + finalClientName + "] Reconectando em 3s...");
                    if (socket != null) { try { socket.close(); } catch (Exception ignored) {} }
                    Thread.sleep(3000);
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void sendRequest(ChatProto.Request req, DataOutputStream out) throws IOException {
        byte[] payload = req.toByteArray();
        out.writeInt(payload.length);
        out.write(payload);
        out.flush();
    }

    private static ChatProto.Response receiveResponse(DataInputStream in) throws IOException {
        int length     = in.readInt();
        byte[] payload = new byte[length];
        in.readFully(payload);
        return ChatProto.Response.parseFrom(payload);
    }
}
