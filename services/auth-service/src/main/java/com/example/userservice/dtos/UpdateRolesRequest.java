package com.example.userservice.dtos;

import jakarta.validation.constraints.NotEmpty;

import java.util.List;

public record UpdateRolesRequest(@NotEmpty(message = "At least one role is required") List<String> roles) {
}
