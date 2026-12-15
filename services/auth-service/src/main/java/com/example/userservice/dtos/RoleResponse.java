package com.example.userservice.dtos;

import com.example.userservice.entities.Role;

public record RoleResponse(Integer id, String name, String description) {
    public static RoleResponse from(Role r) {
        return new RoleResponse(r.getId(), r.getName(), r.getDescription());
    }
}
