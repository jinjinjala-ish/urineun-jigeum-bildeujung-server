package com.golajugaenyang.gateway.security;

import io.lettuce.core.event.connection.ConnectionActivatedEvent;
import io.lettuce.core.resource.ClientResources;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class TokenBlacklistSubscriber {

    private static final String CHANNEL = "token-blacklist";
    private static final String KEY_PREFIX = "blacklist:";
    private static final Duration RESYNC_DELAY = Duration.ofSeconds(1);
    private static final Logger log = LoggerFactory.getLogger(TokenBlacklistSubscriber.class);

    private final TokenBlacklistCache blacklistCache;
    private final ReactiveRedisMessageListenerContainer listenerContainer;
    private final ReactiveStringRedisTemplate reactiveRedisTemplate;
    private final ClientResources clientResources;

    public TokenBlacklistSubscriber(
        TokenBlacklistCache blacklistCache,
        ReactiveRedisConnectionFactory connectionFactory,
        ReactiveStringRedisTemplate reactiveRedisTemplate,
        ClientResources clientResources
    ) {
        this.blacklistCache = blacklistCache;
        this.listenerContainer = new ReactiveRedisMessageListenerContainer(connectionFactory);
        this.reactiveRedisTemplate = reactiveRedisTemplate;
        this.clientResources = clientResources;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void subscribe() {
        recoverFromRedis().block();

        listenerContainer.receive(ChannelTopic.of(CHANNEL))
            .doOnNext(message -> handle(message.getMessage()))
            .subscribe();

        resyncOnReconnect();
    }

    private void resyncOnReconnect() {
        clientResources.eventBus().get()
            .filter(event -> event instanceof ConnectionActivatedEvent)
            .switchMap(event -> Mono.delay(RESYNC_DELAY)
                .then(recoverFromRedis())
                .doOnNext(count -> log.info("Redis 재연결 후 블랙리스트 재동기화: {}건", count))
                .onErrorResume(e -> {
                    log.warn("Redis 재연결 후 블랙리스트 재동기화 실패", e);
                    return Mono.empty();
                }))
            .subscribe();
    }

    private Mono<Long> recoverFromRedis() {
        return reactiveRedisTemplate.scan(ScanOptions.scanOptions().match(KEY_PREFIX + "*").build())
            .flatMap(key -> reactiveRedisTemplate.getExpire(key)
                .filter(ttl -> !ttl.isNegative() && !ttl.isZero())
                .doOnNext(ttl -> {
                    String token = key.substring(KEY_PREFIX.length());
                    blacklistCache.blacklist(token, ttl.getSeconds());
                }))
            .count();
    }

    private void handle(String message) {
        String[] parts = message.split(":");
        if (parts.length != 2) {
            return;
        }

        String token = parts[0];
        long ttlSeconds = Long.parseLong(parts[1]);
        blacklistCache.blacklist(token, ttlSeconds);
    }
}
