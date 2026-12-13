package com.example.userservice.utils;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.io.Decoders;
import io.jsonwebtoken.security.Keys;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.SecretKey;
import java.util.Date;
import java.util.List;

/**
 * Tokens shared by every service:
 *   sub        user id, or "svc:<name>" for a service token
 *   roles      role names (admin, analyst, ...)
 *   token_type "access" or "refresh" (only access tokens open the APIs)
 */
@Component
public class JwtUtil {
    public static final String ACCESS = "access";
    public static final String REFRESH = "refresh";

    private final SecretKey key;
    private final long accessMs;
    private final long refreshMs;
    private final long serviceMs;

    public JwtUtil(@Value("${app.jwt.secret}") String secret,
                   @Value("${app.jwt.access-expiration-ms}") long accessMs,
                   @Value("${app.jwt.refresh-expiration-ms}") long refreshMs,
                   @Value("${app.jwt.service-expiration-ms}") long serviceMs) {
        this.key = Keys.hmacShaKeyFor(Decoders.BASE64.decode(secret));
        this.accessMs = accessMs;
        this.refreshMs = refreshMs;
        this.serviceMs = serviceMs;
    }

    public String accessToken(Integer userId, List<String> roles) {
        return build(String.valueOf(userId), roles, ACCESS, accessMs);
    }

    // No roles inside: they are read again from the database on refresh
    public String refreshToken(Integer userId) {
        return build(String.valueOf(userId), List.of(), REFRESH, refreshMs);
    }

    public String serviceToken(String serviceName) {
        return build("svc:" + serviceName, List.of("service_account"), ACCESS, serviceMs);
    }

    /** Throws JwtException if the token is invalid or expired. */
    public Claims parse(String token) {
        return Jwts.parser().verifyWith(key).build().parseSignedClaims(token).getPayload();
    }

    public long accessExpiresInSeconds() { return accessMs / 1000; }

    public long serviceExpiresInSeconds() { return serviceMs / 1000; }

    private String build(String subject, List<String> roles, String type, long ttlMs) {
        Date now = new Date();
        return Jwts.builder()
                .subject(subject)
                .claim("roles", roles)
                .claim("token_type", type)
                .issuedAt(now)
                .expiration(new Date(now.getTime() + ttlMs))
                .signWith(key)
                .compact();
    }
}
