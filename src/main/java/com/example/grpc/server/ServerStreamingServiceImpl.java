package com.example.grpc.server;

import com.example.grpc.streaming.NotificationRequest;
import com.example.grpc.streaming.NotificationResponse;
import com.example.grpc.streaming.NumberRangeRequest;
import com.example.grpc.streaming.NumberResponse;
import com.example.grpc.streaming.ServerStreamingServiceGrpc;
import io.grpc.stub.StreamObserver;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Implémentation du service Server Streaming
 * Le serveur envoie un flux de données au client en réponse à une requête unique
 * 
 * @author Bendahou Saad
 */
public class ServerStreamingServiceImpl extends ServerStreamingServiceGrpc.ServerStreamingServiceImplBase {

    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @Override
    public void generateNumbers(NumberRangeRequest request, StreamObserver<NumberResponse> responseObserver) {
        int start = request.getStart();
        int end = request.getEnd();
        int step = request.getStep();

        System.out.println("Génération de nombres de " + start + " à " + end + " avec un pas de " + step);

        try {
            for (int i = start; i <= end; i += step) {
                String timestamp = LocalDateTime.now().format(FORMATTER);
                NumberResponse response = NumberResponse.newBuilder()
                        .setNumber(i)
                        .setTimestamp(timestamp)
                        .build();
                
                responseObserver.onNext(response);
                System.out.println("Nombre envoyé: " + i);
                
                // Simulation d'un délai pour voir le streaming
                Thread.sleep(500);
            }
            
            System.out.println("Génération terminée");
            responseObserver.onCompleted();
        } catch (InterruptedException e) {
            System.err.println("Erreur lors de la génération: " + e.getMessage());
            responseObserver.onError(e);
        }
    }

    @Override
    public void streamNotifications(NotificationRequest request, StreamObserver<NotificationResponse> responseObserver) {
        String topic = request.getTopic();
        int count = request.getCount();

        System.out.println("Envoi de " + count + " notifications pour le topic: " + topic);

        try {
            for (int i = 1; i <= count; i++) {
                String timestamp = LocalDateTime.now().format(FORMATTER);
                String notification = String.format("Notification #%d pour le topic '%s'", i, topic);
                
                NotificationResponse response = NotificationResponse.newBuilder()
                        .setNotification(notification)
                        .setSequence(i)
                        .setTimestamp(timestamp)
                        .build();
                
                responseObserver.onNext(response);
                System.out.println("Notification envoyée: " + notification);
                
                // Simulation d'un délai
                Thread.sleep(1000);
            }
            
            System.out.println("Toutes les notifications ont été envoyées");
            responseObserver.onCompleted();
        } catch (InterruptedException e) {
            System.err.println("Erreur lors de l'envoi des notifications: " + e.getMessage());
            responseObserver.onError(e);
        }
    }
}

