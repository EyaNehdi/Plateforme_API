package com.example.userservice.services;

import com.example.userservice.entities.Role;

public interface RoleService {
    Role getByName(String name);
}