# Lancer le projet sur son PC

## 1. Prérequis

| Outil | Pourquoi |
|---|---|
| Docker Desktop (démarré) | tout tourne en conteneurs |
| Node 22 | seulement pour `scripts/init-env.js` et les tests |
| Git | pour cloner |

**Mémoire** : la stack complète prend environ 5 à 6 Go dans Docker. Il faut donner au moins
**8 Go** à Docker.

- Windows (WSL2) : par défaut, Docker reçoit la moitié de la RAM du PC. Pour lui en donner plus,
  créer `C:\Users\<toi>\.wslconfig` avec le contenu ci-dessous, puis lancer `wsl --shutdown` et
  redémarrer Docker Desktop :
  ```ini
  [wsl2]
  memory=8GB
  ```
- Mac : Docker Desktop → Settings → Resources → Memory.

Un PC avec 8 Go de RAM au total est trop juste pour tout lancer : voir le §6.

**Ports utilisés sur le PC** : 3000 à 3007, 4040, 4041, 5433, 7077, 8000, 8082, 8085, 8090,
8025, 9000, 9001, 9090, 16686, 27018. Si l'un d'eux est déjà pris, `docker compose up` l'indique.

## 2. Premier lancement

```bash
git clone <url-du-dépôt>
cd Plateforme_API
git checkout feat/front-srv
node scripts/init-env.js     # crée tous les fichiers .env avec des mots de passe aléatoires
docker compose up -d --build # la première fois : 10 à 20 min, le temps de construire les images
docker compose ps            # attendre que les services soient "healthy" (2 à 3 min après le build)
```

Ce que fait ce premier lancement, tout seul :

- PostgreSQL crée les schémas, les rôles et les données de démo (`db/init`) ;
- MongoDB crée le catalogue ;
- `kafka-init` crée les 7 topics ;
- `minio-init` crée les buckets et les comptes S3 ;
- Spark Streaming démarre et commence à lire Kafka.

Chacun a ses propres mots de passe, dans son `.env` local. Ce fichier n'est jamais envoyé sur
git.

## 3. Se connecter

Front : http://localhost:3000

| Compte | Mot de passe (dans `.env`) | Rôle |
|---|---|---|
| admin@market.local | `ADMIN_PASSWORD` | tout |
| catalog@market.local | `DEMO_PASSWORD` | catalogue |
| analyst@market.local | `DEMO_PASSWORD` | lecture seule |
| logistics@market.local | `DEMO_PASSWORD` | stocks |

Les autres outils :

| Outil | Adresse | Identifiants |
|---|---|---|
| API (passerelle) | http://localhost:8000/v1/... | token JWT de `/v1/auth/login` |
| Swagger d'un service | http://localhost:3001/docs (3002, 3003, 3005) | - |
| GraphQL catalogue | http://localhost:3004/v1/graphql | en-tête `Authorization: Bearer <token>` |
| Simulateur de trafic | http://localhost:8090 | - |
| Mailpit (emails de confirmation) | http://localhost:8025 | - |
| Grafana | http://localhost:3006 | admin / `GRAFANA_ADMIN_PASSWORD` |
| Prometheus | http://localhost:9090 | - |
| Jaeger (traces) | http://localhost:16686 | - |
| Kafka UI | http://localhost:8085 | - |
| Spark (master, streaming, batch) | http://localhost:8082, :4040, :4041 | - |
| MinIO (lakehouse) | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| PostgreSQL (DBeaver) | localhost:5433, base `market` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| MongoDB | localhost:27018 | `MONGO_ROOT_USER` / `MONGO_ROOT_PASSWORD` |

## 4. Avoir des données à montrer

Sur un PC neuf, les écrans temps réel et le lakehouse sont vides au départ. Pour les remplir :

1. **Temps réel** : sur le simulateur (http://localhost:8090), cliquer sur « Démarrer » pour le
   trafic, puis lancer un scénario. Les KPI et les alertes arrivent en 30 s à quelques minutes.
2. **Lakehouse** : le batch tourne seul chaque nuit à 02:00. Pour le lancer tout de suite (environ
   10 min) :
   ```bash
   docker compose exec spark-batch bash run.sh run
   ```
   Ensuite, Grafana (« Market — Ventes temps réel (Spark) », ligne « Batch lakehouse ») montre
   l'exécution, le rapport qualité et le catalogue de données.
3. **Plus de stock** après plusieurs démos : se connecter avec le compte logistics, onglet
   Logistique, changer la quantité.

## 5. Au quotidien

```bash
docker compose up -d                 # démarrer (rapide une fois les images construites)
docker compose stop                  # arrêter en gardant les données
docker compose logs -f orders-service
git pull && node scripts/init-env.js && docker compose up -d --build   # après une mise à jour
```

`init-env.js` ne modifie jamais une valeur existante : il ajoute seulement ce qui manque.

**Ne jamais lancer `docker compose down -v`** : `-v` supprime tous les volumes, donc les bases,
Kafka (`kafka_kafka-data`) et le lakehouse. `docker compose down` sans `-v` ne supprime rien.

## 6. Problèmes fréquents

| Symptôme | Cause et solution |
|---|---|
| `run node scripts/init-env.js first` | il manque le `.env` : lancer `node scripts/init-env.js` |
| `port is already allocated` | un autre programme utilise le port : l'arrêter, ou changer le port à gauche dans `docker-compose.yml` |
| Conteneurs qui redémarrent en boucle, PC très lent | pas assez de RAM pour Docker (§1). Sur un petit PC, ne lancer que le cœur : `docker compose up -d postgres mongo gateway auth-service orders-service inventory-service payment-service catalog-service frontend` |
| Le build de `auth-service` échoue au téléchargement Maven | erreur réseau passagère : relancer `docker compose build auth-service` |
| Les écrans temps réel restent vides | Kafka et Spark mettent 1 à 2 min à démarrer ; ensuite, lancer du trafic avec le simulateur |
| Erreur `\r` ou `bad interpreter` dans un script `.sh` | le dépôt force les fins de ligne LF (`.gitattributes`) : recloner le dépôt dans un nouveau dossier |
| Un service est `unhealthy` | `docker compose logs <service>`, puis `docker compose restart <service>` |

Pour comprendre comment tout fonctionne : `docs/fonctionnement.md`. Pour la démo :
`docs/demo.md`.
