package com.example.userservice.services;

import com.example.userservice.dtos.CreateRoleRequest;
import com.example.userservice.entities.Role;

import java.util.List;
import java.util.Set;

public interface RoleService {
    List<Role> findAll();
    Set<Role> getByNames(List<String> names);
    Role create(CreateRoleRequest request);
}
