package com.example.userservice.dtos;

import java.util.List;

public record AuthResponse(String accessToken, String refreshToken, String tokenType, long expiresIn,
                           String email, List<String> roles) {
}
