package com.example.userservice.services.impl;

import com.example.userservice.dtos.AuthResponse;
import com.example.userservice.dtos.LoginRequest;
import com.example.userservice.dtos.ServiceTokenRequest;
import com.example.userservice.dtos.ServiceTokenResponse;
import com.example.userservice.entities.Role;
import com.example.userservice.entities.User;
import com.example.userservice.services.AuthService;
import com.example.userservice.services.UserService;
import com.example.userservice.utils.JwtUtil;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.AuthenticationException;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class AuthServiceImpl implements AuthService {
    private static final Logger log = LoggerFactory.getLogger(AuthServiceImpl.class);

    private final UserService userService;
    private final AuthenticationManager authenticationManager;
    private final JwtUtil jwtUtil;
    private final Map<String, String> serviceKeys;

    public AuthServiceImpl(UserService userService, AuthenticationManager authenticationManager, JwtUtil jwtUtil,
                           @Value("${app.service-keys}") String serviceKeys) {
        this.userService = userService;
        this.authenticationManager = authenticationManager;
        this.jwtUtil = jwtUtil;
        // "orders-service:key1,dashboard-api:key2"
        this.serviceKeys = Arrays.stream(serviceKeys.split(","))
                .map(String::trim)
                .filter(s -> s.contains(":"))
                .map(s -> s.split(":", 2))
                .collect(Collectors.toMap(p -> p[0], p -> p[1]));
    }

    @Override
    public AuthResponse login(LoginRequest request) {
        String email = request.email().trim().toLowerCase();
        try {
            // checks the bcrypt hash and that the account is active
            authenticationManager.authenticate(new UsernamePasswordAuthenticationToken(email, request.password()));
        } catch (AuthenticationException e) {
            log.warn("401 login refused for {}", email);
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid email or password");
        }
        return tokensFor(userService.getByEmail(email));
    }

    @Override
    public AuthResponse refresh(String refreshToken) {
        Integer userId;
        try {
            Claims claims = jwtUtil.parse(refreshToken);
            if (!JwtUtil.REFRESH.equals(claims.get("token_type", String.class))) {
                throw new JwtException("not a refresh token");
            }
            userId = Integer.valueOf(claims.getSubject());
        } catch (JwtException | IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid or expired refresh token");
        }
        User user = userService.getById(userId);
        if (!user.isActive()) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Account disabled");
        }
        return tokensFor(user);
    }

    @Override
    public ServiceTokenResponse serviceToken(ServiceTokenRequest request) {
        String expected = serviceKeys.get(request.clientId());
        boolean ok = expected != null && MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8), request.apiKey().getBytes(StandardCharsets.UTF_8));
        if (!ok) {
            log.warn("401 service token refused for {}", request.clientId());
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid client id or api key");
        }
        return new ServiceTokenResponse(jwtUtil.serviceToken(request.clientId()), "Bearer",
                jwtUtil.serviceExpiresInSeconds());
    }

    private AuthResponse tokensFor(User user) {
        List<String> roles = user.getRoles().stream().map(Role::getName).sorted().toList();
        return new AuthResponse(
                jwtUtil.accessToken(user.getId(), roles),
                jwtUtil.refreshToken(user.getId()),
                "Bearer",
                jwtUtil.accessExpiresInSeconds(),
                user.getEmail(),
                roles);
    }
}
