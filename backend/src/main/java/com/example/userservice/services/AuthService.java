package com.example.userservice.services;

import com.example.userservice.controllers.AuthController;
import com.example.userservice.dtos.AuthResponse;
import com.example.userservice.dtos.LoginRequest;
import com.example.userservice.dtos.RegisterRequest;
import com.example.userservice.dtos.UserResponse;
import org.springframework.security.core.Authentication;

public interface AuthService {
    AuthResponse register(RegisterRequest request);
    AuthResponse login(LoginRequest request);
    UserResponse me(Authentication authentication);
}