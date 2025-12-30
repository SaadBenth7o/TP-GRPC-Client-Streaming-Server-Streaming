package com.example.grpc.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.io.IOException;

/**
 * Serveur gRPC pour les services de streaming
 * 
 * @author Bendahou Saad
 */
public class StreamingServer {
    private static final int PORT = 50051;
    private Server server;

    public void start() throws IOException {
        server = ServerBuilder.forPort(PORT)
                .addService(new ClientStreamingServiceImpl())
                .addService(new ServerStreamingServiceImpl())
                .build()
                .start();

        System.out.println("Serveur gRPC démarré sur le port " + PORT);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.err.println("Arrêt du serveur...");
            StreamingServer.this.stop();
            System.err.println("Serveur arrêté");
        }));
    }

    public void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        StreamingServer server = new StreamingServer();
        server.start();
        server.blockUntilShutdown();
    }
}

