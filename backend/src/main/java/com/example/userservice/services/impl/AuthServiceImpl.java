package com.example.userservice.services.impl;

import com.example.userservice.dtos.AuthResponse;
import com.example.userservice.dtos.LoginRequest;
import com.example.userservice.dtos.RegisterRequest;
import com.example.userservice.dtos.UserResponse;
import com.example.userservice.entities.Role;
import com.example.userservice.entities.User;
import com.example.userservice.services.AuthService;
import com.example.userservice.services.RoleService;
import com.example.userservice.services.UserService;
import com.example.userservice.utils.JwtUtil;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Set;

public class AuthServiceImpl implements AuthService {

    private final UserService userService;
    private final RoleService roleService;
    private final PasswordEncoder passwordEncoder;   // BCrypt
    private final AuthenticationManager authenticationManager;
    private final JwtUtil jwtUtil;

    public AuthServiceImpl(UserService userService, RoleService roleService, PasswordEncoder passwordEncoder,
                           AuthenticationManager authenticationManager, JwtUtil jwtUtil) {
        this.userService = userService;
        this.roleService = roleService;
        this.passwordEncoder = passwordEncoder;
        this.authenticationManager = authenticationManager;
        this.jwtUtil = jwtUtil;
    }

    @Override
    public AuthResponse register(RegisterRequest request) {
        String email = normalize(request.email());

        if (userService.existsByEmail(email)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Email already registered");
        }

        Role userRole = roleService.getByName("USER");

        User user = new User();
        user.setEmail(email);
        user.setPasswordHash(passwordEncoder.encode(request.password()));
        user.setRoles(Set.of(userRole));
        userService.save(user);

        List<String> roleNames = List.of(userRole.getName());
        return new AuthResponse(jwtUtil.generate(email, roleNames), email, roleNames);
    }

    @Override
    public AuthResponse login(LoginRequest request) {
        // Throws AuthenticationException on bad credentials or a disabled account
        Authentication auth = authenticationManager.authenticate(
                new UsernamePasswordAuthenticationToken(normalize(request.email()), request.password()));

        List<String> roleNames = roleNames(auth);
        return new AuthResponse(jwtUtil.generate(auth.getName(), roleNames), auth.getName(), roleNames);
    }

    @Override
    public UserResponse me(Authentication authentication) {
        return new UserResponse(authentication.getName(), roleNames(authentication));
    }

    private static List<String> roleNames(Authentication auth) {
        return auth.getAuthorities().stream()
                .map(a -> a.getAuthority().replaceFirst("^ROLE_", ""))
                .toList();
    }

    private static String normalize(String email) {
        return email.trim().toLowerCase();
    }
}
