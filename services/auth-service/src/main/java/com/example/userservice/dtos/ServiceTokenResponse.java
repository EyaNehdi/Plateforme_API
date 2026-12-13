package com.example.userservice.dtos;

public record ServiceTokenResponse(String accessToken, String tokenType, long expiresIn) {
}
