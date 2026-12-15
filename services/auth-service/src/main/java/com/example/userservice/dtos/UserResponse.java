package com.example.userservice.dtos;

import com.example.userservice.entities.Role;
import com.example.userservice.entities.User;

import java.time.Instant;
import java.util.List;

public record UserResponse(Integer id, String email, boolean active, Instant createdAt, List<String> roles) {
    public static UserResponse from(User u) {
        return new UserResponse(u.getId(), u.getEmail(), u.isActive(), u.getCreatedAt(),
                u.getRoles().stream().map(Role::getName).sorted().toList());
    }
}
