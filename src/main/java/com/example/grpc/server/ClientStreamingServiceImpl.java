package com.example.grpc.server;

import com.example.grpc.streaming.ClientStreamingServiceGrpc;
import com.example.grpc.streaming.MessageRequest;
import com.example.grpc.streaming.NumberRequest;
import com.example.grpc.streaming.SumResponse;
import com.example.grpc.streaming.SummaryResponse;
import io.grpc.stub.StreamObserver;

import java.util.ArrayList;
import java.util.List;

/**
 * Implémentation du service Client Streaming
 * Le client envoie un flux de données, le serveur traite et retourne une réponse unique
 * 
 * @author Bendahou Saad
 */
public class ClientStreamingServiceImpl extends ClientStreamingServiceGrpc.ClientStreamingServiceImplBase {

    @Override
    public StreamObserver<NumberRequest> calculateSum(StreamObserver<SumResponse> responseObserver) {
        return new StreamObserver<NumberRequest>() {
            private int sum = 0;
            private int count = 0;

            @Override
            public void onNext(NumberRequest request) {
                int number = request.getNumber();
                sum += number;
                count++;
                System.out.println("Reçu le nombre: " + number + " (somme actuelle: " + sum + ")");
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Erreur dans le stream client: " + t.getMessage());
                responseObserver.onError(t);
            }

            @Override
            public void onCompleted() {
                System.out.println("Client a terminé l'envoi. Total: " + count + " nombres, Somme: " + sum);
                SumResponse response = SumResponse.newBuilder()
                        .setSum(sum)
                        .setCount(count)
                        .setMessage("Calcul terminé avec succès")
                        .build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
            }
        };
    }

    @Override
    public StreamObserver<MessageRequest> processMessages(StreamObserver<SummaryResponse> responseObserver) {
        return new StreamObserver<MessageRequest>() {
            private List<String> messages = new ArrayList<>();
            private int totalPriority = 0;

            @Override
            public void onNext(MessageRequest request) {
                messages.add(request.getContent());
                totalPriority += request.getPriority();
                System.out.println("Message reçu: " + request.getContent() + " (priorité: " + request.getPriority() + ")");
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Erreur dans le traitement des messages: " + t.getMessage());
                responseObserver.onError(t);
            }

            @Override
            public void onCompleted() {
                String summary = String.format("Traitement de %d messages terminé. Priorité totale: %d", 
                        messages.size(), totalPriority);
                System.out.println(summary);
                
                SummaryResponse response = SummaryResponse.newBuilder()
                        .setTotalMessages(messages.size())
                        .setSummary(summary)
                        .build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
            }
        };
    }
}

