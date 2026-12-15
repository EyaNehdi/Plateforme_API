// Every call goes through the gateway: it checks the JWT, then each service checks the role
export const API_URL = "http://localhost:8000/v1";

export class ApiError extends Error {
  constructor(status, code, message, extra = {}) {
    super(message);
    this.status = status;
    this.code = code;
    Object.assign(this, extra);
  }
}

// Access tokens last 15 min: on a 401 we try once with the refresh token
async function refreshSession() {
  const refreshToken = localStorage.getItem("refreshToken");
  if (!refreshToken) return false;
  const res = await fetch(`${API_URL}/auth/refresh`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ refreshToken }),
  });
  if (!res.ok) return false;
  const data = await res.json();
  localStorage.setItem("token", data.accessToken);
  localStorage.setItem("refreshToken", data.refreshToken);
  return true;
}

async function send(path, { method = "GET", body, headers = {}, timeoutMs = 15000 }, retry = true) {
  const token = localStorage.getItem("token");
  let res;
  try {
    res = await fetch(API_URL + path, {
      method,
      headers: {
        ...(body && { "Content-Type": "application/json" }),
        ...(token && { Authorization: `Bearer ${token}` }),
        ...headers,
      },
      body: body ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    if (err.name === "TimeoutError") {
      throw new ApiError(0, "timeout", `Pas de réponse après ${timeoutMs / 1000} s`);
    }
    throw new ApiError(
      0,
      "network",
      "Impossible de joindre la gateway (docker compose est lancé ?)"
    );
  }

  if (res.status === 401 && retry && token && (await refreshSession())) {
    return send(path, { method, body, headers, timeoutMs }, false);
  }
  if (res.status === 401 && token) window.dispatchEvent(new Event("session-expired"));

  const data = res.status === 204 ? null : await res.json().catch(() => ({}));
  return { res, data };
}

export async function api(path, options = {}) {
  const { res, data } = await send(path, options);
  if (!res.ok) {
    const { error, message, ...extra } = data || {};
    throw new ApiError(res.status, error, message || `Erreur ${res.status}`, extra);
  }
  return data;
}

// GraphQL (catalog-service): the error code is in extensions.code, the HTTP status follows it
export async function gql(query, variables = {}) {
  const { res, data } = await send("/graphql", { method: "POST", body: { query, variables } });
  const first = data?.errors?.[0];
  if (first) {
    const { code, ...extra } = first.extensions || {};
    throw new ApiError(res.status, code, first.message, extra);
  }
  if (!res.ok) throw new ApiError(res.status, "error", `Erreur ${res.status}`);
  return data.data;
}

export const euros = (cents) =>
  (cents / 100).toLocaleString("fr-FR", { style: "currency", currency: "EUR" });
