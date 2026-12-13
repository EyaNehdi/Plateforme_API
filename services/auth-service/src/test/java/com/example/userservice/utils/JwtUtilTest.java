package com.example.userservice.utils;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class JwtUtilTest {

    private static final String SECRET = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";

    private final JwtUtil jwt = new JwtUtil(SECRET, 900_000, 604_800_000, 300_000);

    @Test
    void accessTokenCarriesUserIdAndRoles() {
        Claims c = jwt.parse(jwt.accessToken(42, List.of("analyst")));
        assertEquals("42", c.getSubject());
        assertEquals(List.of("analyst"), c.get("roles", List.class));
        assertEquals("access", c.get("token_type", String.class));
        assertTrue(c.getExpiration().getTime() - c.getIssuedAt().getTime() <= 900_000);
    }

    @Test
    void refreshTokenHasNoRoles() {
        Claims c = jwt.parse(jwt.refreshToken(42));
        assertEquals("refresh", c.get("token_type", String.class));
        assertTrue(c.get("roles", List.class).isEmpty());
    }

    @Test
    void serviceTokenHasServiceAccountRole() {
        Claims c = jwt.parse(jwt.serviceToken("orders-service"));
        assertEquals("svc:orders-service", c.getSubject());
        assertEquals(List.of("service_account"), c.get("roles", List.class));
    }

    @Test
    void expiredTokenIsRejected() {
        JwtUtil shortLived = new JwtUtil(SECRET, -1000, -1000, -1000);
        String token = shortLived.accessToken(1, List.of("admin"));
        assertThrows(JwtException.class, () -> jwt.parse(token));
    }

    @Test
    void tamperedTokenIsRejected() {
        String token = jwt.accessToken(1, List.of("analyst"));
        String tampered = token.substring(0, token.length() - 2) + "xx";
        assertThrows(JwtException.class, () -> jwt.parse(tampered));
    }
}
