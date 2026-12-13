package com.example.userservice.security;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.access.AccessDeniedHandler;
import org.springframework.stereotype.Component;

import java.io.IOException;

// Every 401 / 403 is answered in JSON and written to the logs (who, what, when)
@Component
public class RefusalHandler implements AuthenticationEntryPoint, AccessDeniedHandler {
    private static final Logger log = LoggerFactory.getLogger(RefusalHandler.class);

    @Override
    public void commence(HttpServletRequest req, HttpServletResponse res, AuthenticationException e) throws IOException {
        // behind the gateway's auth_request, the real call is in the X-Original-* headers
        String method = req.getHeader("X-Original-Method") != null ? req.getHeader("X-Original-Method") : req.getMethod();
        String uri = req.getHeader("X-Original-URI") != null ? req.getHeader("X-Original-URI") : req.getRequestURI();
        log.warn("401 {} {} user=anonymous", method, uri);
        write(res, 401, "unauthorized", "Missing, invalid or expired token");
    }

    @Override
    public void handle(HttpServletRequest req, HttpServletResponse res, AccessDeniedException e) throws IOException {
        var auth = SecurityContextHolder.getContext().getAuthentication();
        String user = auth != null ? auth.getName() : "anonymous";
        String roles = auth != null ? auth.getAuthorities().toString() : "[]";
        log.warn("403 {} {} user={} roles={}", req.getMethod(), req.getRequestURI(), user, roles);
        write(res, 403, "forbidden", "Your role does not allow this action");
    }

    private static void write(HttpServletResponse res, int status, String error, String message) throws IOException {
        res.setStatus(status);
        res.setContentType("application/json");
        res.getWriter().write("{\"error\":\"" + error + "\",\"message\":\"" + message + "\"}");
    }
}
