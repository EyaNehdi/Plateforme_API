package com.example.userservice.controllers;

import com.example.userservice.dtos.CreateRoleRequest;
import com.example.userservice.dtos.CreateUserRequest;
import com.example.userservice.dtos.RoleResponse;
import com.example.userservice.dtos.UpdateRolesRequest;
import com.example.userservice.dtos.UserResponse;
import com.example.userservice.services.RoleService;
import com.example.userservice.services.UserService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;

import java.util.List;

// Only the admin role gets here (see SecurityConfig)
@RestController
@RequestMapping("/v1/admin")
public class AdminController {
    private static final Logger log = LoggerFactory.getLogger(AdminController.class);

    private final UserService userService;
    private final RoleService roleService;

    public AdminController(UserService userService, RoleService roleService) {
        this.userService = userService;
        this.roleService = roleService;
    }

    @GetMapping("/users")
    public List<UserResponse> users() {
        return userService.findAll().stream().map(UserResponse::from).toList();
    }

    @PostMapping("/users")
    @ResponseStatus(HttpStatus.CREATED)
    public UserResponse createUser(@Valid @RequestBody CreateUserRequest req, Authentication auth) {
        UserResponse created = UserResponse.from(userService.create(req));
        log.info("admin user={} created user {} with roles {}", auth.getName(), created.email(), created.roles());
        return created;
    }

    @PutMapping("/users/{id}/roles")
    public UserResponse updateRoles(@PathVariable Integer id, @Valid @RequestBody UpdateRolesRequest req,
                                    Authentication auth) {
        UserResponse updated = UserResponse.from(userService.updateRoles(id, req.roles()));
        log.info("admin user={} set roles of user {} to {}", auth.getName(), id, updated.roles());
        return updated;
    }

    @GetMapping("/roles")
    public List<RoleResponse> roles() {
        return roleService.findAll().stream().map(RoleResponse::from).toList();
    }

    @PostMapping("/roles")
    @ResponseStatus(HttpStatus.CREATED)
    public RoleResponse createRole(@Valid @RequestBody CreateRoleRequest req, Authentication auth) {
        RoleResponse created = RoleResponse.from(roleService.create(req));
        log.info("admin user={} created role {}", auth.getName(), created.name());
        return created;
    }
}
