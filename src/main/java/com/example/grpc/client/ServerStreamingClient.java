package com.example.grpc.client;

import com.example.grpc.streaming.NotificationRequest;
import com.example.grpc.streaming.NotificationResponse;
import com.example.grpc.streaming.NumberRangeRequest;
import com.example.grpc.streaming.NumberResponse;
import com.example.grpc.streaming.ServerStreamingServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Client pour tester le Server Streaming
 * Le client reçoit un flux de données du serveur
 * 
 * @author Bendahou Saad
 */
public class ServerStreamingClient {
    private final ManagedChannel channel;
    private final ServerStreamingServiceGrpc.ServerStreamingServiceStub asyncStub;

    public ServerStreamingClient(String host, int port) {
        channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        asyncStub = ServerStreamingServiceGrpc.newStub(channel);
    }

    public void shutdown() throws InterruptedException {
        channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }

    /**
     * Test de génération de nombres avec server streaming
     */
    public void testGenerateNumbers() throws InterruptedException {
        System.out.println("\n=== Test Server Streaming: GenerateNumbers ===");
        
        NumberRangeRequest request = NumberRangeRequest.newBuilder()
                .setStart(1)
                .setEnd(10)
                .setStep(2)
                .build();

        final CountDownLatch finishLatch = new CountDownLatch(1);

        asyncStub.generateNumbers(request, new StreamObserver<NumberResponse>() {
            @Override
            public void onNext(NumberResponse response) {
                System.out.println("Nombre reçu: " + response.getNumber() + 
                                 " (timestamp: " + response.getTimestamp() + ")");
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Erreur: " + t.getMessage());
                finishLatch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("Réception terminée");
                finishLatch.countDown();
            }
        });

        finishLatch.await(1, TimeUnit.MINUTES);
    }

    /**
     * Test de notifications avec server streaming
     */
    public void testStreamNotifications() throws InterruptedException {
        System.out.println("\n=== Test Server Streaming: StreamNotifications ===");
        
        NotificationRequest request = NotificationRequest.newBuilder()
                .setTopic("Java gRPC")
                .setCount(5)
                .build();

        final CountDownLatch finishLatch = new CountDownLatch(1);

        asyncStub.streamNotifications(request, new StreamObserver<NotificationResponse>() {
            @Override
            public void onNext(NotificationResponse response) {
                System.out.println("Notification #" + response.getSequence() + ": " + 
                                 response.getNotification() + 
                                 " (timestamp: " + response.getTimestamp() + ")");
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Erreur: " + t.getMessage());
                finishLatch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("Toutes les notifications ont été reçues");
                finishLatch.countDown();
            }
        });

        finishLatch.await(1, TimeUnit.MINUTES);
    }

    public static void main(String[] args) throws InterruptedException {
        ServerStreamingClient client = new ServerStreamingClient("localhost", 50051);
        
        try {
            client.testGenerateNumbers();
            client.testStreamNotifications();
        } finally {
            client.shutdown();
        }
    }
}

