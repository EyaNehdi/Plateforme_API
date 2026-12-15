package com.example.userservice.services.impl;

import com.example.userservice.dtos.CreateRoleRequest;
import com.example.userservice.entities.Role;
import com.example.userservice.repositories.RoleRepository;
import com.example.userservice.services.RoleService;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

@Service
public class RoleServiceImpl implements RoleService {

    // Technical role, only found in service tokens: never given to a person
    private static final String SERVICE_ACCOUNT = "service_account";

    private final RoleRepository roleRepository;

    public RoleServiceImpl(RoleRepository roleRepository) {
        this.roleRepository = roleRepository;
    }

    @Override
    @Transactional(readOnly = true)
    public List<Role> findAll() {
        return roleRepository.findAll();
    }

    @Override
    @Transactional(readOnly = true)
    public Set<Role> getByNames(List<String> names) {
        if (names.contains(SERVICE_ACCOUNT)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "service_account cannot be given to a user");
        }
        Set<Role> found = new HashSet<>(roleRepository.findByNameIn(names));
        if (found.size() != new HashSet<>(names).size()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown role in " + names);
        }
        return found;
    }

    @Override
    @Transactional
    public Role create(CreateRoleRequest request) {
        if (roleRepository.existsByName(request.name())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Role already exists");
        }
        return roleRepository.save(Role.builder()
                .name(request.name())
                .description(request.description())
                .build());
    }
}
