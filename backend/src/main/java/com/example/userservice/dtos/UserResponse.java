package com.example.userservice.dtos;

import java.util.List;

public record UserResponse(String email, List<String> roles) {
}
