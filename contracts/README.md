# Contracts

Written before the code. Every service follows them, whatever its language.

| File | Service | Type |
|---|---|---|
| `orders.v1.yaml` | orders-service (3001) | OpenAPI 3 (REST) |
| `inventory.v1.yaml` | inventory-service (3002) | OpenAPI 3 (REST) |
| `payments.v1.yaml` | payment-service (3003) | OpenAPI 3 (REST) |
| `catalog.v1.graphql` | catalog-service (3004) | GraphQL schema |

The Node services load their YAML at startup (express-openapi-validator): a request that does
not match the contract is refused with 400 before reaching the code. The YAML is also served as
Swagger UI on `/docs` of each service (e.g. http://localhost:3002/docs).

To change an API: change the contract first, tell the team, then the code.
A breaking change (field removed or renamed) means a new version: `/v2`, `orders.v2.yaml`.

## Rules shared by every service

**Versions**: every route starts with `/v1`.

**Money**: integers in cents (`amountCents`, `priceCents`), never floats.

**Errors**: always `{"error": "<code>", "message": "<text>"}`, sometimes with extra fields
(`productId`, `dependency`).

| Status | When |
|---|---|
| 400 | body or parameters do not match the contract |
| 401 | no token, invalid or expired token |
| 403 | valid token, but its role is not in the `x-roles` of the operation |
| 404 | resource not found |
| 409 | conflict with the current state (not enough stock, duplicate...) |
| 422 | the request refers to something unusable (unknown or archived product) |
| 503 | a service needed to answer is down |

**JWT** (made by auth-service, HS256, base64 secret `JWT_SECRET` shared by all services):

```json
{ "sub": "3", "roles": ["analyst"], "token_type": "access", "iat": 1797198285, "exp": 1797199185 }
```

- `sub`: user id, or `svc:<name>` for a service token
- only `token_type = access` opens the APIs (a refresh token gets 401)
- user tokens last 15 min, service tokens 5 min

**Calls between services** do not go through the gateway: they use the docker-compose name
(`http://inventory-service:3002`) and a service token (`service_account` role) obtained with
`POST /v1/auth/service-token` and the service's own `clientId` / `apiKey`.
