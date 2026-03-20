package com.chat;

import com.chat.grpc.ChatProto;
import java.io.*;
import java.net.Socket;

public class Client {
    public static void main(String[] args) {
        String serverAddress = System.getenv("SERVER_HOST");
        if (serverAddress == null) serverAddress = "localhost";
        
        String portEnv = System.getenv("SERVER_PORT");
        int serverPort = (portEnv != null) ? Integer.parseInt(portEnv) : 5000;
        
        String clientNamesEnv = System.getenv("CLIENT_NAMES");
        if (clientNamesEnv == null) clientNamesEnv = "DefaultUser";
        String[] clientNames = clientNamesEnv.split(",");
        
        String channelNamesEnv = System.getenv("CHANNEL_NAMES");
        String[] channelNames = channelNamesEnv != null ? channelNamesEnv.split(",") : new String[0];

        try {
            Thread.sleep(5000);

            for (int i = 0; i < clientNames.length; i++) {
                String clientName = clientNames[i].trim();
                String chName1 = (i < channelNames.length) ? channelNames[i].trim() : "Canal_" + clientName;

                try (Socket socket = new Socket(serverAddress, serverPort);
                     DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                     DataInputStream in = new DataInputStream(socket.getInputStream())) {

                    System.out.println("\n=== Sessao Iniciada: " + clientName + " ===");

                    // 1. Login
                    ChatProto.LoginRequest loginReq = ChatProto.LoginRequest.newBuilder().setUsername(clientName).build();
                    ChatProto.Request req = ChatProto.Request.newBuilder()
                            .setTimestamp(System.currentTimeMillis())
                            .setLogin(loginReq)
                            .build();

                    System.out.println("-> Solicitando login...");
                    sendRequest(req, out);
                    ChatProto.Response res = receiveResponse(in);

                    if (res != null && res.hasLogin()) {
                        if (res.getLogin().getSuccess()) {
                            System.out.println("<- Login aceito! (Timestamp Servidor: " + res.getTimestamp() + ")");
                        } else {
                            System.out.println("<- Falha no login: " + res.getLogin().getErrorMessage());
                        }
                    }

                    Thread.sleep(1000);

                    // 2. Criar canal
                    ChatProto.CreateChannelRequest createReq = ChatProto.CreateChannelRequest.newBuilder().setChannelName(chName1).build();
                    ChatProto.Request req2 = ChatProto.Request.newBuilder()
                            .setTimestamp(System.currentTimeMillis())
                            .setCreateChannel(createReq)
                            .build();

                    System.out.println("\n-> Solicitando criacao do canal '" + chName1 + "'...");
                    sendRequest(req2, out);
                    ChatProto.Response res2 = receiveResponse(in);

                    if (res2 != null && res2.hasCreateChannel()) {
                        if (res2.getCreateChannel().getSuccess()) {
                            System.out.println("<- Canal criado com sucesso.");
                        } else {
                            System.out.println("<- Erro ao criar canal: " + res2.getCreateChannel().getErrorMessage());
                        }
                    }

                    Thread.sleep(1000);

                    // 3. Listar canais
                    ChatProto.ListChannelsRequest listReq = ChatProto.ListChannelsRequest.newBuilder().build();
                    ChatProto.Request req3 = ChatProto.Request.newBuilder()
                            .setTimestamp(System.currentTimeMillis())
                            .setListChannels(listReq)
                            .build();

                    System.out.println("\n-> Solicitando lista de canais abertos...");
                    sendRequest(req3, out);
                    ChatProto.Response res3 = receiveResponse(in);

                    if (res3 != null && res3.hasListChannels()) {
                        System.out.println("<- Canais disponiveis da rede: " + res3.getListChannels().getChannelsList());
                    }
                    
                    System.out.println("=== Sessao finalizada para: " + clientName + " ===\n");
                }
                Thread.sleep(1500);
            }

            System.out.println("Todas as trocas de mensagens concluidas com sucesso.");
            while(true) {
                Thread.sleep(60000);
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
