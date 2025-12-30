package com.example.grpc.client;

import com.example.grpc.streaming.ClientStreamingServiceGrpc;
import com.example.grpc.streaming.MessageRequest;
import com.example.grpc.streaming.NumberRequest;
import com.example.grpc.streaming.SumResponse;
import com.example.grpc.streaming.SummaryResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Client pour tester le Client Streaming
 * Le client envoie un flux de données au serveur
 * 
 * @author Bendahou Saad
 */
public class ClientStreamingClient {
    private final ManagedChannel channel;
    private final ClientStreamingServiceGrpc.ClientStreamingServiceStub asyncStub;

    public ClientStreamingClient(String host, int port) {
        channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        asyncStub = ClientStreamingServiceGrpc.newStub(channel);
    }

    public void shutdown() throws InterruptedException {
        channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }

    /**
     * Test du calcul de somme avec client streaming
     */
    public void testCalculateSum() throws InterruptedException {
        System.out.println("\n=== Test Client Streaming: CalculateSum ===");
        
        final CountDownLatch finishLatch = new CountDownLatch(1);

        StreamObserver<NumberRequest> requestObserver = asyncStub.calculateSum(
                new StreamObserver<SumResponse>() {
                    @Override
                    public void onNext(SumResponse response) {
                        System.out.println("Réponse du serveur:");
                        System.out.println("  Somme: " + response.getSum());
                        System.out.println("  Nombre d'éléments: " + response.getCount());
                        System.out.println("  Message: " + response.getMessage());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.err.println("Erreur: " + t.getMessage());
                        finishLatch.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        System.out.println("Stream terminé");
                        finishLatch.countDown();
                    }
                });

        // Envoi de nombres au serveur
        int[] numbers = {10, 20, 30, 40, 50};
        for (int number : numbers) {
            NumberRequest request = NumberRequest.newBuilder()
                    .setNumber(number)
                    .build();
            requestObserver.onNext(request);
            System.out.println("Nombre envoyé: " + number);
            
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        requestObserver.onCompleted();
        finishLatch.await(1, TimeUnit.MINUTES);
    }

    /**
     * Test du traitement de messages avec client streaming
     */
    public void testProcessMessages() throws InterruptedException {
        System.out.println("\n=== Test Client Streaming: ProcessMessages ===");
        
        final CountDownLatch finishLatch = new CountDownLatch(1);

        StreamObserver<MessageRequest> requestObserver = asyncStub.processMessages(
                new StreamObserver<SummaryResponse>() {
                    @Override
                    public void onNext(SummaryResponse response) {
                        System.out.println("Résumé du serveur:");
                        System.out.println("  Total messages: " + response.getTotalMessages());
                        System.out.println("  Résumé: " + response.getSummary());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.err.println("Erreur: " + t.getMessage());
                        finishLatch.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        System.out.println("Traitement terminé");
                        finishLatch.countDown();
                    }
                });

        // Envoi de messages
        String[] messages = {"Message 1", "Message 2", "Message 3", "Message 4"};
        int[] priorities = {1, 2, 3, 4};
        
        for (int i = 0; i < messages.length; i++) {
            MessageRequest request = MessageRequest.newBuilder()
                    .setContent(messages[i])
                    .setPriority(priorities[i])
                    .build();
            requestObserver.onNext(request);
            System.out.println("Message envoyé: " + messages[i] + " (priorité: " + priorities[i] + ")");
            
            try {
                Thread.sleep(400);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        requestObserver.onCompleted();
        finishLatch.await(1, TimeUnit.MINUTES);
    }

    public static void main(String[] args) throws InterruptedException {
        ClientStreamingClient client = new ClientStreamingClient("localhost", 50051);
        
        try {
            client.testCalculateSum();
            client.testProcessMessages();
        } finally {
            client.shutdown();
        }
    }
}

