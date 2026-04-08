package com.chat;

import com.chat.grpc.ChatProto;
import java.io.*;
import java.net.Socket;
import java.util.*;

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

    public static void main(String[] args) {
        String serverAddress = System.getenv("SERVER_HOST");
        if (serverAddress == null) serverAddress = "localhost";

        String portEnv = System.getenv("SERVER_PORT");
        int serverPort = (portEnv != null) ? Integer.parseInt(portEnv) : 5000;

        String pubsubProxy = System.getenv("PUBSUB_PROXY");
        if (pubsubProxy == null) pubsubProxy = "proxy_pubsub";

        String clientName = System.getenv("CLIENT_NAME");
        if (clientName == null) clientName = "Bot_" + new Random().nextInt(1000);

        try {
            Thread.sleep(8000);

            org.zeromq.ZContext zmqContext = new org.zeromq.ZContext();
            org.zeromq.ZMQ.Socket subSocket = zmqContext.createSocket(org.zeromq.SocketType.SUB);
            subSocket.connect("tcp://" + pubsubProxy + ":5558");

            Set<String> subscribedTopics = Collections.synchronizedSet(new HashSet<>());

            Thread subThread = new Thread(() -> {
                while (running) {
                    try {
                        byte[] topicBytes = subSocket.recv(0);
                        byte[] payload = subSocket.recv(0);
                        if (topicBytes != null && payload != null) {
                            ChatProto.PubSubMessage msg = ChatProto.PubSubMessage.parseFrom(payload);
                            long recvTimestamp = System.currentTimeMillis();
                            System.out.println("[SUB] Canal: " + msg.getChannelName()
                                    + " | De: " + msg.getSender()
                                    + " | Msg: " + msg.getMessage()
                                    + " | Enviado: " + msg.getTimestamp()
                                    + " | Recebido: " + recvTimestamp);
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

            Socket socket = new Socket(serverAddress, serverPort);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());

            System.out.println("\n=== " + clientName + " conectado ===");

            ChatProto.LoginRequest loginReq = ChatProto.LoginRequest.newBuilder()
                    .setUsername(clientName).build();
            ChatProto.Request reqLogin = ChatProto.Request.newBuilder()
                    .setTimestamp(System.currentTimeMillis())
                    .setLogin(loginReq).build();
            System.out.println("-> Login: " + clientName);
            sendRequest(reqLogin, out);
            ChatProto.Response resLogin = receiveResponse(in);
            if (resLogin != null && resLogin.hasLogin()) {
                if (resLogin.getLogin().getSuccess()) {
                    System.out.println("<- Autenticado (Timestamp: " + resLogin.getTimestamp() + ")");
                } else {
                    System.out.println("<- Falha: " + resLogin.getLogin().getErrorMessage());
                }
            }

            Thread.sleep(1000);

            ChatProto.Request reqList = ChatProto.Request.newBuilder()
                    .setTimestamp(System.currentTimeMillis())
                    .setListChannels(ChatProto.ListChannelsRequest.newBuilder().build()).build();
            System.out.println("\n-> Listando canais...");
            sendRequest(reqList, out);
            ChatProto.Response resList = receiveResponse(in);
            List<String> availableChannels = new ArrayList<>();
            if (resList != null && resList.hasListChannels()) {
                availableChannels = new ArrayList<>(resList.getListChannels().getChannelsList());
                System.out.println("<- Canais: " + availableChannels);
            }

            if (availableChannels.size() < 5) {
                String newChannel = "Canal_" + clientName;
                ChatProto.Request reqCreate = ChatProto.Request.newBuilder()
                        .setTimestamp(System.currentTimeMillis())
                        .setCreateChannel(ChatProto.CreateChannelRequest.newBuilder()
                                .setChannelName(newChannel).build()).build();
                System.out.println("-> Criando canal: " + newChannel);
                sendRequest(reqCreate, out);
                ChatProto.Response resCreate = receiveResponse(in);
                if (resCreate != null && resCreate.hasCreateChannel()) {
                    if (resCreate.getCreateChannel().getSuccess()) {
                        System.out.println("<- Canal criado");
                        availableChannels.add(newChannel);
                    } else {
                        System.out.println("<- " + resCreate.getCreateChannel().getErrorMessage());
                    }
                }
            }

            Thread.sleep(500);

            ChatProto.Request reqList2 = ChatProto.Request.newBuilder()
                    .setTimestamp(System.currentTimeMillis())
                    .setListChannels(ChatProto.ListChannelsRequest.newBuilder().build()).build();
            sendRequest(reqList2, out);
            ChatProto.Response resList2 = receiveResponse(in);
            if (resList2 != null && resList2.hasListChannels()) {
                availableChannels = new ArrayList<>(resList2.getListChannels().getChannelsList());
            }

            Random rand = new Random();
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

            System.out.println("\n=== Iniciando loop de publicacao ===");
            while (true) {
                if (availableChannels.isEmpty()) {
                    Thread.sleep(5000);
                    continue;
                }

                String targetChannel = availableChannels.get(rand.nextInt(availableChannels.size()));

                for (int i = 0; i < 10; i++) {
                    String msgText = RANDOM_MESSAGES[rand.nextInt(RANDOM_MESSAGES.length)];
                    ChatProto.PublishRequest pubReq = ChatProto.PublishRequest.newBuilder()
                            .setChannelName(targetChannel)
                            .setMessage(msgText).build();
                    ChatProto.Request reqPub = ChatProto.Request.newBuilder()
                            .setTimestamp(System.currentTimeMillis())
                            .setPublish(pubReq).build();
                    sendRequest(reqPub, out);
                    ChatProto.Response resPub = receiveResponse(in);
                    if (resPub != null && resPub.hasPublish()) {
                        if (resPub.getPublish().getSuccess()) {
                            System.out.println("[PUB] " + clientName + " -> " + targetChannel + ": " + msgText);
                        } else {
                            System.out.println("[PUB] Erro: " + resPub.getPublish().getErrorMessage());
                        }
                    }
                    Thread.sleep(1000);
                }

                Thread.sleep(2000);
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
        int length = in.readInt();
        byte[] payload = new byte[length];
        in.readFully(payload);
        return ChatProto.Response.parseFrom(payload);
    }
}
