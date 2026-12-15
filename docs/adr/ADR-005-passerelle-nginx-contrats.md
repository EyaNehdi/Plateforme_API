# ADR-005 : passerelle NGINX et API définies par contrat

- Statut : accepté (2026-12-15)
- Volet : Plateforme API

## Contexte

Six services HTTP (auth, commandes, stock, paiement, catalogue, dashboard) doivent être exposés
derrière un seul point d'entrée, avec authentification JWT, rôles, limitation de débit et une
documentation d'API à jour.

## Options étudiées

| Option | Pour | Contre |
|---|---|---|
| **NGINX + `auth_request`** | léger (quelques Mo de RAM), configuration lisible dans un seul fichier, `limit_req` intégré | pas de portail développeur, pas de plugins |
| Kong | plugins JWT et rate limit, admin API | une base de données en plus, plus de RAM |
| Traefik | découverte automatique des conteneurs | JWT seulement par middleware externe ou plugin |

Pour les API : contrat écrit d'abord (OpenAPI 3, et schéma GraphQL pour le catalogue), ou code
d'abord avec une documentation générée après.

## Décision

NGINX sur le port 8000. Chaque route protégée appelle `/_verify` (`auth_request`) : l'auth-service
vérifie le JWT et renvoie l'utilisateur et ses rôles en en-têtes. Débit limité à 30 req/min sur
le login et 20 req/s sur l'API. Les routes de métriques sont en lecture seule (GET).

Les contrats (`contracts/*.yaml`) sont écrits avant le code et validés à chaque requête par
`express-openapi-validator` : une requête non conforme au contrat est refusée (400) avant
d'atteindre le code.

CAP/BASE : sans objet ici (la passerelle ne garde aucun état). Elle protège les services, et un
service en panne répond 503 grâce au circuit breaker.

## Conséquences

- Positives : un seul port à ouvrir. Les erreurs 401 et 403 sont homogènes. La documentation de
  l'API est le contrat lui-même.
- Négatives : chaque requête protégée fait un appel de plus à l'auth-service.
- Risques : l'auth-service devient un point de passage obligé. Plan B : vérifier la signature
  du JWT directement dans NGINX (module `njs` ou `auth_jwt`), ou passer à Kong si des plugins
  deviennent nécessaires. Les contrats, eux, restent les mêmes.
