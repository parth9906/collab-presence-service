package com.parth_collab.presence_service.security;

import io.jsonwebtoken.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class JwtAuthFilter {

    @Value("${jwt.secret}")
    private String jwtSecret;

    public Mono<String> validateTokenAndGetUserId(String token) {
        try {
            Claims claims = Jwts.parser()
                    .setSigningKey(jwtSecret)
                    .parseClaimsJws(token)
                    .getBody();
            return Mono.just(claims.getSubject());
        } catch (JwtException e) {
            return Mono.empty();
        }
    }
}
