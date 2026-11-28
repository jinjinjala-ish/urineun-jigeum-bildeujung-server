package com.golajugaenyang.gateway.security;

import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import reactor.core.publisher.Mono;

public class RedisBlacklistJwtDecoder implements ReactiveJwtDecoder {

    private static final String KEY_PREFIX = "blacklist:";

    private final ReactiveJwtDecoder delegate;
    private final ReactiveStringRedisTemplate redisTemplate;

    public RedisBlacklistJwtDecoder(ReactiveJwtDecoder delegate, ReactiveStringRedisTemplate redisTemplate) {
        this.delegate = delegate;
        this.redisTemplate = redisTemplate;
    }

    @Override
    public Mono<Jwt> decode(String token) {
        return delegate.decode(token)
            .flatMap(jwt -> redisTemplate.hasKey(KEY_PREFIX + token)
                .flatMap(blacklisted -> blacklisted
                    ? Mono.error(new BadJwtException("로그아웃된 토큰입니다."))
                    : Mono.just(jwt)));
    }
}
