package com.example.userservice.controllers;

import com.example.userservice.dtos.AuthResponse;
import com.example.userservice.dtos.LoginRequest;
import com.example.userservice.dtos.RefreshRequest;
import com.example.userservice.dtos.ServiceTokenRequest;
import com.example.userservice.dtos.ServiceTokenResponse;
import com.example.userservice.dtos.UserResponse;
import com.example.userservice.services.AuthService;
import com.example.userservice.services.UserService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/auth")
public class AuthController {

    private final AuthService authService;
    private final UserService userService;

    public AuthController(AuthService authService, UserService userService) {
        this.authService = authService;
        this.userService = userService;
    }

    @PostMapping("/login")
    public AuthResponse login(@Valid @RequestBody LoginRequest req) {
        return authService.login(req);
    }

    @PostMapping("/refresh")
    public AuthResponse refresh(@Valid @RequestBody RefreshRequest req) {
        return authService.refresh(req.refreshToken());
    }

    // For services: clientId + apiKey give a 5 min token with the service_account role
    @PostMapping("/service-token")
    public ServiceTokenResponse serviceToken(@Valid @RequestBody ServiceTokenRequest req) {
        return authService.serviceToken(req);
    }

    @GetMapping("/me")
    public UserResponse me(Authentication auth) {
        return UserResponse.from(userService.getById(Integer.valueOf(auth.getName())));
    }

    // Called by the gateway (nginx auth_request): 204 if the token is valid, 401 otherwise
    @GetMapping("/verify")
    public ResponseEntity<Void> verify() {
        return ResponseEntity.noContent().build();
    }
}
