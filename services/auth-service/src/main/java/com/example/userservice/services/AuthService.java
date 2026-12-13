package com.example.userservice.services;

import com.example.userservice.dtos.AuthResponse;
import com.example.userservice.dtos.LoginRequest;
import com.example.userservice.dtos.ServiceTokenRequest;
import com.example.userservice.dtos.ServiceTokenResponse;

public interface AuthService {
    AuthResponse login(LoginRequest request);
    AuthResponse refresh(String refreshToken);
    ServiceTokenResponse serviceToken(ServiceTokenRequest request);
}
