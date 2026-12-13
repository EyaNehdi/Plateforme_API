package com.example.userservice.dtos;

import jakarta.validation.constraints.NotBlank;

public record ServiceTokenRequest(
        @NotBlank(message = "clientId is required") String clientId,
        @NotBlank(message = "apiKey is required") String apiKey) {
}
