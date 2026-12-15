package com.example.userservice.services;

import com.example.userservice.dtos.CreateUserRequest;
import com.example.userservice.entities.User;

import java.util.List;

public interface UserService {
    User getById(Integer id);
    User getByEmail(String email);
    List<User> findAll();
    User create(CreateUserRequest request);
    User updateRoles(Integer id, List<String> roleNames);
}
