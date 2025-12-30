package com.example.grpc.client;

/**
 * Client principal qui teste tous les services de streaming
 * 
 * @author Bendahou Saad
 */
public class StreamingClient {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Démarrage des tests gRPC Streaming ===\n");

        // Test Client Streaming
        System.out.println(">>> Tests Client Streaming <<<");
        ClientStreamingClient clientStreaming = new ClientStreamingClient("localhost", 50051);
        try {
            clientStreaming.testCalculateSum();
            clientStreaming.testProcessMessages();
        } finally {
            clientStreaming.shutdown();
        }

        // Test Server Streaming
        System.out.println("\n>>> Tests Server Streaming <<<");
        ServerStreamingClient serverStreaming = new ServerStreamingClient("localhost", 50051);
        try {
            serverStreaming.testGenerateNumbers();
            serverStreaming.testStreamNotifications();
        } finally {
            serverStreaming.shutdown();
        }

        System.out.println("\n=== Tous les tests sont terminés ===");
    }
}

