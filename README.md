# Prototype d'Architecture Lambda

Ce projet implémente un prototype fonctionnel de l'architecture Lambda pour le traitement de données en batch et en streaming.

## Architecture

Le projet suit l'architecture Lambda avec trois couches principales :

1. **Batch Layer** : Traitement par lots des données historiques
2. **Speed Layer** : Traitement en temps réel des flux de données
3. **Serving Layer** : Fusion des résultats batch et streaming

## Structure du Projet

```
.
├── docker-compose.yaml      # Configuration Docker pour Kafka, Hadoop et Spark
├── config                    # Configuration Hadoop
├── app/
│   ├── datasets/
│   │   └── transactions.json # Données de test
│   ├── batch_job.py          # Script Batch Layer
│   ├── streaming_job.py      # Script Speed Layer
│   └── serving_layer.py      # Script Serving Layer
└── README.md
```

## Prérequis

- Docker
- Docker Compose

## Démarrage

1. Démarrer les services :
```bash
docker-compose up -d
```

2. Vérifier que les conteneurs sont actifs :
```bash
docker-compose ps
```

## Utilisation

### Phase 1 : Batch Layer

Exécuter le traitement batch :
```bash
docker exec -it spark-master spark-submit --master spark://spark-master:7077 /opt/spark/app/batch_job.py
```

Les résultats seront générés dans `app/batch_output/`.

### Phase 2 : Speed Layer

1. Créer le topic Kafka :
```bash
docker exec -it broker kafka-topics.sh --create --topic transactions --bootstrap-server localhost:9092
```

2. Démarrer le job streaming :
```bash
docker exec -it spark-master spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 /opt/spark/app/streaming_job.py
```

3. Envoyer des messages de test :
```bash
docker exec -it broker kafka-console-producer.sh --topic transactions --bootstrap-server localhost:9092
```

Puis envoyer des messages au format JSON :
```
{"customer": "Ali", "amount": 50}
{"customer": "Sara", "amount": 30}
```

### Phase 3 : Serving Layer

Exécuter la fusion des vues :
```bash
docker exec -it spark-master python3 /opt/spark/app/serving_layer.py
```

## Technologies Utilisées

- **Apache Spark** : Traitement batch et streaming
- **Apache Kafka** : Ingestion de flux de données
- **Apache Hadoop** : Stockage distribué (HDFS)
- **Docker** : Conteneurisation des services

