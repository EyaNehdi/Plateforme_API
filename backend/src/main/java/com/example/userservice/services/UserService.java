package com.example.userservice.services;

import com.example.userservice.entities.User;

public interface UserService {
    boolean existsByEmail(String email);
    User getByEmail(String email);
    User save(User user);
}
