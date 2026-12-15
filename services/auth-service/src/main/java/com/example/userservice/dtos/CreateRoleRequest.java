package com.example.userservice.dtos;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

public record CreateRoleRequest(
        @NotBlank(message = "Name is required")
        @Pattern(regexp = "[a-z_]{3,40}", message = "Name must be lowercase letters and underscores")
        String name,

        @NotBlank(message = "Description is required")
        String description) {
}
