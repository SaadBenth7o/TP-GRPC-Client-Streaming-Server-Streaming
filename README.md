# TP gRPC - Client Streaming et Server Streaming

**Auteur:** Bendahou Saad

## Description

Ce projet implémente une solution Java complète utilisant gRPC avec deux types de streaming :
- **Client Streaming** : Le client envoie un flux de données au serveur qui retourne une réponse unique
- **Server Streaming** : Le serveur envoie un flux de données au client en réponse à une requête unique

## Architecture

Le projet est organisé en plusieurs composants :

### Services gRPC

1. **ClientStreamingService** : Service où le client envoie un stream de données
   - `calculateSum` : Le client envoie des nombres, le serveur retourne la somme
   - `processMessages` : Le client envoie des messages, le serveur retourne un résumé

2. **ServerStreamingService** : Service où le serveur envoie un stream de données
   - `generateNumbers` : Le serveur génère et envoie une séquence de nombres
   - `streamNotifications` : Le serveur envoie un flux de notifications

### Structure du projet

```
src/
├── main/
│   ├── java/
│   │   └── com/example/grpc/
│   │       ├── server/
│   │       │   ├── StreamingServer.java          # Serveur principal
│   │       │   ├── ClientStreamingServiceImpl.java
│   │       │   └── ServerStreamingServiceImpl.java
│   │       └── client/
│   │           ├── StreamingClient.java          # Client principal
│   │           ├── ClientStreamingClient.java
│   │           └── ServerStreamingClient.java
│   └── proto/
│       └── streaming.proto                       # Définition des services
```

## Prérequis

- Java 11 ou supérieur
- Maven 3.6 ou supérieur

## Compilation et exécution

### 1. Compiler le projet

```bash
mvn clean compile
```

Cette commande va :
- Compiler les fichiers `.proto` en code Java
- Générer les classes gRPC nécessaires
- Compiler le code source Java

### 2. Démarrer le serveur

```bash
mvn exec:java -Dexec.mainClass="com.example.grpc.server.StreamingServer"
```

Le serveur démarre sur le port **50051**.

### 3. Exécuter les clients

Dans un autre terminal :

**Client complet (tous les tests) :**
```bash
mvn exec:java -Dexec.mainClass="com.example.grpc.client.StreamingClient"
```

**Client Streaming uniquement :**
```bash
mvn exec:java -Dexec.mainClass="com.example.grpc.client.ClientStreamingClient"
```

**Server Streaming uniquement :**
```bash
mvn exec:java -Dexec.mainClass="com.example.grpc.client.ServerStreamingClient"
```

## Fonctionnement

### Client Streaming

Dans le mode **Client Streaming**, le client envoie plusieurs messages au serveur qui les traite et retourne une réponse unique :

- **calculateSum** : Le client envoie une série de nombres (10, 20, 30, 40, 50). Le serveur calcule la somme et retourne le résultat avec le nombre d'éléments reçus.

- **processMessages** : Le client envoie plusieurs messages avec des priorités. Le serveur traite tous les messages et retourne un résumé avec le total de messages et la priorité totale.

### Server Streaming

Dans le mode **Server Streaming**, le client envoie une requête unique et le serveur répond avec un flux de données :

- **generateNumbers** : Le client demande une séquence de nombres (début, fin, pas). Le serveur génère et envoie chaque nombre un par un avec un timestamp.

- **streamNotifications** : Le client demande un certain nombre de notifications pour un topic. Le serveur envoie les notifications une par une avec un numéro de séquence et un timestamp.

## Points techniques

- Utilisation de `StreamObserver` pour gérer les flux de données asynchrones
- Utilisation de `CountDownLatch` pour synchroniser les opérations asynchrones dans les clients
- Gestion des erreurs avec `onError` dans les observers
- Protocole gRPC avec communication bidirectionnelle asynchrone

## Notes

- Le serveur utilise le port 50051 par défaut
- Les délais dans le code (Thread.sleep) sont présents pour visualiser le streaming en action
- Les timestamps sont générés pour chaque message afin de montrer le flux temporel

