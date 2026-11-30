<<<<<<< HEAD
# 🔐 Collecte, centralisation et analyse Big Data des logs de sécurité

> **Projet de fin de module** — Écosystème Big Data avancé (2026–2027)
> **ISET Nabeul** — Licence L3 RSI (Réseaux et Systèmes Informatiques)
> **Réalisé par : Med Rayene Trabelsi**

---

## 📑 Sommaire

1. [Présentation](#-présentation)
2. [Architecture globale](#-architecture-globale)
3. [Chaîne de traitement des données](#-chaîne-de-traitement-des-données)
4. [Services Docker](#-services-docker)
5. [Arborescence du projet](#-arborescence-du-projet)
6. [Démarrage rapide](#-démarrage-rapide)
7. [Règles de détection](#-règles-de-détection)
8. [Sources dockerisées (sans VM)](#-sources-dockerisées-sans-vm)
9. [Scénarios de test](#-scénarios-de-test)
10. [Commandes utiles](#-commandes-utiles)
11. [Limites](#-limites)
12. [Auteur](#-auteur)

---

## 🎯 Présentation

Ce projet met en place une plateforme **Big Data de supervision de la sécurité** capable de :

- **Collecter** les journaux de plusieurs sources (serveur web Linux, contrôleur de domaine Active Directory) ;
- **Centraliser et normaliser** ces journaux dans un schéma commun ;
- **Transporter** les événements en continu via Kafka ;
- **Analyser en temps réel** avec Spark Structured Streaming et **détecter 4 types d'attaques** ;
- **Stocker** les données (HDFS/Parquet) et les **indexer** (Elasticsearch) ;
- **Visualiser** les événements et alertes dans Kibana.

**Chaîne complète :**

`Filebeat / Winlogbeat → Logstash → Kafka → Spark Structured Streaming → HDFS/Parquet + Elasticsearch → Kibana`

---

## 🏗️ Architecture globale

### Machines du laboratoire

| Machine | Système | Adresse IP | Rôle |
|---|---|---|---|
| `web01` | Ubuntu 24.04 | 192.168.100.10 | Nginx, SSH, Filebeat |
| `dc01` | Windows Server 2022 | 192.168.100.20 | Active Directory, DNS, Winlogbeat |
| `bigdata01` | Ubuntu 24.04 + Docker | 192.168.100.30 | Plateforme Docker Compose |

### Schéma d'architecture

```mermaid
flowchart LR
    subgraph SOURCES["🖥️ Sources de logs"]
        direction TB
        W["web01<br/>Nginx + SSH<br/>192.168.100.10"]
        D["dc01<br/>Active Directory<br/>192.168.100.20"]
        FB["Filebeat"]
        WB["Winlogbeat"]
        W --> FB
        D --> WB
    end

    subgraph BIGDATA["🐳 bigdata01 — Docker Compose (192.168.100.30)"]
        direction LR
        LS["Logstash<br/>normalisation"]
        K[("Kafka<br/>topic security-logs")]
        SP["Spark Streaming<br/>nettoyage + 4 règles"]
        HD[("HDFS<br/>Parquet")]
        ES[("Elasticsearch")]
        KB["Kibana<br/>:5601"]

        LS --> K --> SP
        SP --> HD
        SP --> ES --> KB
    end

    FB -- ":5044" --> LS
    WB -- ":5045" --> LS

    style SOURCES fill:#eef6ff,stroke:#4a90d9
    style BIGDATA fill:#fff7e6,stroke:#e0a030
```

---

## 🔄 Chaîne de traitement des données

```mermaid
sequenceDiagram
    autonumber
    participant S as Source (web01 / dc01)
    participant A as Agent (Filebeat / Winlogbeat)
    participant L as Logstash
    participant K as Kafka
    participant SP as Spark Streaming
    participant H as HDFS (Parquet)
    participant E as Elasticsearch
    participant KB as Kibana

    S->>A: Génération des logs
    A->>L: Envoi des événements bruts
    L->>L: Normalisation (schéma commun)
    L->>K: Publication sur security-logs
    K->>SP: Consommation en flux continu
    SP->>SP: Nettoyage + règles R1 à R4
    SP->>H: Archivage des événements (Parquet)
    SP->>E: Indexation des événements et alertes
    E->>KB: Visualisation et tableaux de bord
```

### Rôle de chaque étape

| Étape | Composant | Fonction |
|---|---|---|
| 1. Collecte | Filebeat / Winlogbeat | Lecture et expédition des logs depuis les sources |
| 2. Normalisation | Logstash | Transformation vers un schéma commun |
| 3. Transport | Kafka (KRaft) | File de messages distribuée et tamponnée |
| 4. Traitement | Spark Structured Streaming | Nettoyage, détection d'attaques en temps réel |
| 5. Stockage | HDFS / Parquet | Archivage long terme, analyses batch |
| 6. Indexation | Elasticsearch | Recherche rapide et agrégations |
| 7. Visualisation | Kibana | Tableaux de bord et alertes |

---

## 🐳 Services Docker

| Service | Image | Port(s) | Description |
|---|---|---|---|
| `kafka` | `apache/kafka:4.3.1` (KRaft) | interne 9092 | Bus de messages |
| `logstash` | `logstash:8.19.21` | 5044 (Filebeat), 5045 (Winlogbeat) | Ingestion et normalisation |
| `namenode` / `datanode` | `apache/hadoop:3.4.1` | 9870 (interface HDFS) | Stockage distribué |
| `elasticsearch` | `elasticsearch:8.19.21` | 127.0.0.1:9200 | Moteur d'indexation |
| `kibana` | `kibana:8.19.21` | 5601 | Visualisation |
| `spark` | `apache/spark:3.5.7` | 4040 (interface Spark) | Traitement en streaming |

---

## 📂 Arborescence du projet

```text
.
├── docker-compose.yml           # les 7 services de la plateforme
├── docker-compose.sources.yml   # sources dockerisées (web01, filebeat, dc01-sim)
├── hadoop.env                   # configuration HDFS
├── logstash/
│   └── pipeline/                # normalisation (schéma commun) + sortie Kafka
├── spark/
│   └── app/
│       ├── detection.py         # streaming : nettoyage, stockage, 4 règles
│       └── analyse_hdfs.py      # relecture Parquet et agrégations
├── scripts/
│   └── init.sh                  # topic Kafka, dossiers HDFS, index Elasticsearch
├── docker/
│   └── web01/                   # image du serveur web01 dockerisé
└── sources/
    ├── web01/filebeat.yml       # agent Linux
    └── dc01/winlogbeat.yml      # agent Windows
```

---

## 🚀 Démarrage rapide

**Prérequis :** Docker + Docker Compose, 6 Go de RAM, et la commande :

```bash
sudo sysctl -w vm.max_map_count=262144
```

**Lancement :**

```bash
=======
🔐 Collecte, centralisation et analyse Big Data des logs de sécurité

Projet de fin de module — Écosystème Big Data avancé (2026–2027) ISET Nabeul — Licence L3 RSI (Réseaux et Systèmes Informatiques) Réalisé par : Med Rayene Trabelsi
📑 Sommaire
Présentation
Architecture globale
Chaîne de traitement des données
Services Docker
Arborescence du projet
Démarrage rapide
Règles de détection
Sources dockerisées (sans VM)
Scénarios de test
Commandes utiles
Limites
Auteur
🎯 Présentation

Ce projet met en place une plateforme Big Data de supervision de la sécurité capable de :

Collecter les journaux de plusieurs sources (serveur web Linux, contrôleur de domaine Active Directory) ;
Centraliser et normaliser ces journaux dans un schéma commun ;
Transporter les événements en continu via Kafka ;
Analyser en temps réel avec Spark Structured Streaming et détecter 4 types d'attaques ;
Stocker les données (HDFS/Parquet) et les indexer (Elasticsearch) ;
Visualiser les événements et alertes dans Kibana.

Chaîne complète :

Filebeat / Winlogbeat → Logstash → Kafka → Spark Structured Streaming → HDFS/Parquet + Elasticsearch → Kibana

🏗️ Architecture globale
Machines du laboratoire
Machine	Système	Adresse IP	Rôle
web01	Ubuntu 24.04	192.168.100.10	Nginx, SSH, Filebeat
dc01	Windows Server 2022	192.168.100.20	Active Directory, DNS, Winlogbeat
bigdata01	Ubuntu 24.04 + Docker	192.168.100.30	Plateforme Docker Compose
Schéma d'architecture
🐳 bigdata01 — Docker Compose (192.168.100.30)
🖥️ Sources de logs
:5044
:5045
web01Nginx + SSH192.168.100.10
dc01Active Directory192.168.100.20
Filebeat
Winlogbeat
Logstashnormalisation
Kafkatopic security-logs
Spark Streamingnettoyage + 4 règles
HDFSParquet
Elasticsearch
Kibana:5601
🔄 Chaîne de traitement des données
Kibana
Elasticsearch
HDFS (Parquet)
Spark Streaming
Kafka
Logstash
Agent (Filebeat / Winlogbeat)
Source (web01 / dc01)
Kibana
Elasticsearch
HDFS (Parquet)
Spark Streaming
Kafka
Logstash
Agent (Filebeat / Winlogbeat)
Source (web01 / dc01)
Génération des logs
1
Envoi des événements bruts
2
Normalisation (schéma commun)
3
Publication sur security-logs
4
Consommation en flux continu
5
Nettoyage + règles R1 à R4
6
Archivage des événements (Parquet)
7
Indexation des événements et alertes
8
Visualisation et tableaux de bord
9
Rôle de chaque étape
Étape	Composant	Fonction
1. Collecte	Filebeat / Winlogbeat	Lecture et expédition des logs depuis les sources
2. Normalisation	Logstash	Transformation vers un schéma commun
3. Transport	Kafka (KRaft)	File de messages distribuée et tamponnée
4. Traitement	Spark Structured Streaming	Nettoyage, détection d'attaques en temps réel
5. Stockage	HDFS / Parquet	Archivage long terme, analyses batch
6. Indexation	Elasticsearch	Recherche rapide et agrégations
7. Visualisation	Kibana	Tableaux de bord et alertes
🐳 Services Docker
Service	Image	Port(s)	Description
kafka	apache/kafka:4.3.1 (KRaft)	interne 9092	Bus de messages
logstash	logstash:8.19.21	5044 (Filebeat), 5045 (Winlogbeat)	Ingestion et normalisation
namenode / datanode	apache/hadoop:3.4.1	9870 (interface HDFS)	Stockage distribué
elasticsearch	elasticsearch:8.19.21	127.0.0.1:9200	Moteur d'indexation
kibana	kibana:8.19.21	5601	Visualisation
spark	apache/spark:3.5.7	4040 (interface Spark)	Traitement en streaming
📂 Arborescence du projet
text
.
├── docker-compose.yml           # les 7 services de la plateforme
├── docker-compose.sources.yml   # sources dockerisées (web01, filebeat, dc01-sim)
├── hadoop.env                   # configuration HDFS
├── logstash/
│   └── pipeline/                # normalisation (schéma commun) + sortie Kafka
├── spark/
│   └── app/
│       ├── detection.py         # streaming : nettoyage, stockage, 4 règles
│       └── analyse_hdfs.py      # relecture Parquet et agrégations
├── scripts/
│   └── init.sh                  # topic Kafka, dossiers HDFS, index Elasticsearch
├── docker/
│   └── web01/                   # image du serveur web01 dockerisé
└── sources/
    ├── web01/filebeat.yml       # agent Linux
    └── dc01/winlogbeat.yml      # agent Windows
🚀 Démarrage rapide

Prérequis : Docker + Docker Compose, 6 Go de RAM, et la commande :

bash
sudo sysctl -w vm.max_map_count=262144

Lancement :

bash
>>>>>>> 014977a42a35557e1488aeef758f34458d6deccb
docker compose up -d
sleep 90
./scripts/init.sh
docker compose restart spark
docker compose ps

<<<<<<< HEAD
**Accès Kibana :** <http://192.168.100.30:5601>

> ⚠️ **Arrêt :** utiliser `docker compose stop`.
> Ne pas utiliser `docker compose down` : les données HDFS sont stockées dans les conteneurs.

```mermaid
flowchart LR
    A["docker compose up -d"] --> B["sleep 90<br/>attente des services"]
    B --> C["./scripts/init.sh<br/>topic + HDFS + index"]
    C --> D["docker compose restart spark"]
    D --> E["docker compose ps<br/>vérification"]
    E --> F["✅ Plateforme prête"]
```

---

## 🛡️ Règles de détection

Les règles sont implémentées dans `spark/app/detection.py` (fenêtres temporelles glissantes en streaming).

| Règle | Détection | Condition | Fenêtre | Seuil |
|---|---|---|---|---|
| **R1** | Brute force Active Directory | Échecs 4771 / 4625 pour un même compte | 5 min | ≥ 5 |
| **R2** | Brute force SSH | `ssh_failed_password` depuis une même IP | 2 min | ≥ 5 |
| **R3** | Pic d'erreurs HTTP | Erreurs 4xx/5xx depuis une même IP | 1 min | ≥ 10 |
| **R4** | Compte verrouillé | Événement 4740 | Immédiat | 1 |

```mermaid
flowchart TD
    E["Événement normalisé<br/>(depuis Kafka)"] --> T{"Type d'événement ?"}

    T -- "4771 / 4625" --> R1["R1 — Brute force AD<br/>fenêtre 5 min"]
    T -- "ssh_failed_password" --> R2["R2 — Brute force SSH<br/>fenêtre 2 min"]
    T -- "HTTP 4xx / 5xx" --> R3["R3 — Pic d'erreurs HTTP<br/>fenêtre 1 min"]
    T -- "4740" --> R4["R4 — Compte verrouillé<br/>immédiat"]

    R1 -- "≥ 5 échecs / compte" --> A["🚨 [ALERTE]"]
    R2 -- "≥ 5 échecs / IP" --> A
    R3 -- "≥ 10 erreurs / IP" --> A
    R4 -- "1 événement" --> A

    A --> ES[("Elasticsearch<br/>+ Kibana")]

    style A fill:#ffe5e5,stroke:#d9534f
```

---

## 📦 Sources dockerisées (sans VM)

Les deux VMs sources peuvent être remplacées par des conteneurs, définis dans `docker-compose.sources.yml` (chargé automatiquement grâce au fichier `.env`).

| Conteneur | Remplace | Rôle |
|---|---|---|
| `web01` | VM web01 | Ubuntu 24.04 + Nginx + SSH + rsyslog (image construite depuis `docker/web01/`) |
| `filebeat-web01` | Filebeat de web01 | Lit les logs de web01 (volume partagé) et les envoie à Logstash `:5044` |
| `dc01-sim` | VM dc01 (Windows AD) | Simulateur Python : événements au format Windows (4768, 4624, 4771, 4740, 4767) vers Logstash `:5046` |

> ℹ️ Active Directory ne peut pas tourner dans Docker sous Linux : `dc01-sim` **simule** ses événements de sécurité, avec les mêmes champs que Winlogbeat.

```mermaid
flowchart LR
    subgraph DOCKER["🐳 Sources dockerisées"]
        direction TB
        W["web01<br/>Nginx + SSH + rsyslog"]
        FB["filebeat-web01"]
        SIM["dc01-sim<br/>simulateur Python AD"]
        W -- "volume partagé<br/>(logs)" --> FB
    end

    LS["Logstash"]
    FB -- ":5044" --> LS
    SIM -- ":5046" --> LS
    LS --> K[("Kafka")]

    style DOCKER fill:#f0fff0,stroke:#5cb85c
```

---

## 🧪 Scénarios de test

| Test | Commande | Objectif |
|---|---|---|
| **T1** — Accès Web | `curl http://localhost:8080` | Générer un log Nginx |
| **T3** — Échec SSH | `ssh -p 2222 utilisateur-fictif@localhost` | Alimenter la règle R2 |
| **T4** — Échec AD | `docker exec dc01-sim python /app/sim.py echec bob.test 1` | Générer un échec d'authentification |
| **T5** — Succès AD | `docker exec dc01-sim python /app/sim.py succes alice.test` | Générer une connexion réussie |
| **R1 + R4** — Brute force | `docker exec dc01-sim python /app/sim.py brute bob.test` | Brute force + verrouillage du compte |
| **Reset** — Déverrouillage | `docker exec dc01-sim python /app/sim.py deverrouiller bob.test` | Déverrouiller le compte |

```bash
=======
Accès Kibana : http://192.168.100.30:5601

⚠️ Arrêt : utiliser docker compose stop. Ne pas utiliser docker compose down : les données HDFS sont stockées dans les conteneurs.

docker compose up -d
sleep 90attente des services
./scripts/init.shtopic + HDFS + index
docker compose restartspark
docker compose psvérification
✅ Plateforme prête
🛡️ Règles de détection

Les règles sont implémentées dans spark/app/detection.py (fenêtres temporelles glissantes en streaming).

Règle	Détection	Condition	Fenêtre	Seuil
R1	Brute force Active Directory	Échecs 4771 / 4625 pour un même compte	5 min	≥ 5
R2	Brute force SSH	ssh_failed_password depuis une même IP	2 min	≥ 5
R3	Pic d'erreurs HTTP	Erreurs 4xx/5xx depuis une même IP	1 min	≥ 10
R4	Compte verrouillé	Événement 4740	Immédiat	1
4771 / 4625
ssh_failed_password
HTTP 4xx / 5xx
4740
≥ 5 échecs / compte
≥ 5 échecs / IP
≥ 10 erreurs / IP
1 événement
Événement normalisé(depuis Kafka)
Type d'événement ?
R1 — Brute force ADfenêtre 5 min
R2 — Brute force SSHfenêtre 2 min
R3 — Pic d'erreurs HTTPfenêtre 1 min
R4 — Compte verrouilléimmédiat
🚨 [ALERTE]
Elasticsearch+ Kibana
📦 Sources dockerisées (sans VM)

Les deux VMs sources peuvent être remplacées par des conteneurs, définis dans docker-compose.sources.yml (chargé automatiquement grâce au fichier .env).

Conteneur	Remplace	Rôle
web01	VM web01	Ubuntu 24.04 + Nginx + SSH + rsyslog (image construite depuis docker/web01/)
filebeat-web01	Filebeat de web01	Lit les logs de web01 (volume partagé) et les envoie à Logstash :5044
dc01-sim	VM dc01 (Windows AD)	Simulateur Python : événements au format Windows (4768, 4624, 4771, 4740, 4767) vers Logstash :5046

ℹ️ Active Directory ne peut pas tourner dans Docker sous Linux : dc01-sim simule ses événements de sécurité, avec les mêmes champs que Winlogbeat.

🐳 Sources dockerisées
volume partagé(logs)
:5044
:5046
web01Nginx + SSH + rsyslog
filebeat-web01
dc01-simsimulateur Python AD
Logstash
Kafka
🧪 Scénarios de test
Test	Commande	Objectif
T1 — Accès Web	curl http://localhost:8080	Générer un log Nginx
T3 — Échec SSH	ssh -p 2222 utilisateur-fictif@localhost	Alimenter la règle R2
T4 — Échec AD	docker exec dc01-sim python /app/sim.py echec bob.test 1	Générer un échec d'authentification
T5 — Succès AD	docker exec dc01-sim python /app/sim.py succes alice.test	Générer une connexion réussie
R1 + R4 — Brute force	docker exec dc01-sim python /app/sim.py brute bob.test	Brute force + verrouillage du compte
Reset — Déverrouillage	docker exec dc01-sim python /app/sim.py deverrouiller bob.test	Déverrouiller le compte
bash
>>>>>>> 014977a42a35557e1488aeef758f34458d6deccb
curl http://localhost:8080                                     # accès Web (T1)
ssh -p 2222 utilisateur-fictif@localhost                       # échec SSH (T3)
docker exec dc01-sim python /app/sim.py echec bob.test 1       # échec AD (T4)
docker exec dc01-sim python /app/sim.py succes alice.test      # succès AD (T5)
docker exec dc01-sim python /app/sim.py brute bob.test         # brute force + verrouillage (R1, R4)
docker exec dc01-sim python /app/sim.py deverrouiller bob.test # déverrouillage
<<<<<<< HEAD
```

---

## 🛠️ Commandes utiles

**Afficher les alertes générées par Spark :**

```bash
docker logs spark 2>&1 | grep "\[ALERTE\]"
```

**Lire 5 messages du topic Kafka :**

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic security-logs --from-beginning --max-messages 5
```

**Lister les données archivées dans HDFS :**

```bash
docker exec namenode hdfs dfs -ls -R /security-logs
```

**Relire les fichiers Parquet et lancer les agrégations :**

```bash
=======
🛠️ Commandes utiles

Afficher les alertes générées par Spark :

bash
docker logs spark 2>&1 | grep "\[ALERTE\]"

Lire 5 messages du topic Kafka :

bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic security-logs --from-beginning --max-messages 5

Lister les données archivées dans HDFS :

bash
docker exec namenode hdfs dfs -ls -R /security-logs

Relire les fichiers Parquet et lancer les agrégations :

bash
>>>>>>> 014977a42a35557e1488aeef758f34458d6deccb
docker run --rm --network bigdata \
  -v "$PWD/spark/app:/opt/spark-app:ro" \
  apache/spark:3.5.7 \
  /opt/spark/bin/spark-submit --master local[2] /opt/spark-app/analyse_hdfs.py
<<<<<<< HEAD
```

---

## ⚠️ Limites

Ce projet est une **maquette de laboratoire** :

- un seul nœud par service ;
- pas de TLS ;
- sécurité Elasticsearch désactivée ;
- comptes de test fictifs ;
- le contrôleur de domaine Windows (Active Directory) ne peut pas être conteneurisé sous Linux : les deux sources restent des VMs, leurs configurations se trouvent dans `sources/` (ou sont simulées par `dc01-sim`).

---

## 👤 Auteur

**Med Rayene Trabelsi**
Étudiant en Licence L3 RSI — ISET Nabeul
Projet : *Écosystème Big Data avancé* — Année universitaire 2026–2027

---

<p align="center">
  <sub>© 2026 Med Rayene Trabelsi — ISET Nabeul · Projet académique à but pédagogique</sub>
</p>
=======
⚠️ Limites

Ce projet est une maquette de laboratoire :

un seul nœud par service ;
pas de TLS ;
sécurité Elasticsearch désactivée ;
comptes de test fictifs ;
le contrôleur de domaine Windows (Active Directory) ne peut pas être conteneurisé sous Linux : les deux sources restent des VMs, leurs configurations se trouvent dans sources/ (ou sont simulées par dc01-sim).
👤 Auteur

Med Rayene Trabelsi Étudiant en Licence L3 RSI — ISET Nabeul Projet : Écosystème Big Data avancé — Année universitaire 2026–2027
>>>>>>> 014977a42a35557e1488aeef758f34458d6deccb
