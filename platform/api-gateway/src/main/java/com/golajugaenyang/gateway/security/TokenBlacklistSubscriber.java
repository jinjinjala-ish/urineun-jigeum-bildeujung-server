package com.golajugaenyang.gateway.security;

import io.lettuce.core.event.connection.ConnectionActivatedEvent;
import io.lettuce.core.resource.ClientResources;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.connection.ReactiveSubscription;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

@Component
public class TokenBlacklistSubscriber {

    private static final String CHANNEL = "token-blacklist";
    private static final String KEY_PREFIX = "blacklist:";
    private static final Duration RESYNC_DELAY = Duration.ofSeconds(1);
    private static final Logger log = LoggerFactory.getLogger(TokenBlacklistSubscriber.class);

    private static final Duration RETRY_MIN_BACKOFF = Duration.ofSeconds(1);
    private static final Duration RETRY_MAX_BACKOFF = Duration.ofSeconds(30);

    private final TokenBlacklistCache blacklistCache;
    private final ReactiveRedisConnectionFactory connectionFactory;
    private final ReactiveStringRedisTemplate reactiveRedisTemplate;
    private final ClientResources clientResources;

    public TokenBlacklistSubscriber(
        TokenBlacklistCache blacklistCache,
        ReactiveRedisConnectionFactory connectionFactory,
        ReactiveStringRedisTemplate reactiveRedisTemplate,
        ClientResources clientResources
    ) {
        this.blacklistCache = blacklistCache;
        this.connectionFactory = connectionFactory;
        this.reactiveRedisTemplate = reactiveRedisTemplate;
        this.clientResources = clientResources;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void subscribe() {
        createListenerContainer()
            .retryWhen(retryForever("블랙리스트 구독 연결"))
            .flatMap(container -> container.receiveLater(ChannelTopic.of(CHANNEL)))
            .flatMapMany(messages -> {
                log.info("블랙리스트 채널 구독 완료, 복구 시작");
                Mono<String> recovery = recoverFromRedis()
                    .retryWhen(retryForever("블랙리스트 복구"))
                    .doOnNext(count -> log.info("기동 시 블랙리스트 복구: {}건", count))
                    .then(Mono.empty());
                return messages.map(ReactiveSubscription.Message::getMessage).mergeWith(recovery);
            })
            .subscribe(
                this::handle,
                e -> log.error("블랙리스트 구독이 종료되었습니다", e)
            );

        resyncOnReconnect();
    }

    private Mono<ReactiveRedisMessageListenerContainer> createListenerContainer() {
        return Mono.fromCallable(() -> new ReactiveRedisMessageListenerContainer(connectionFactory))
            .subscribeOn(Schedulers.boundedElastic());
    }

    private Retry retryForever(String task) {
        return Retry.backoff(Long.MAX_VALUE, RETRY_MIN_BACKOFF)
            .maxBackoff(RETRY_MAX_BACKOFF)
            .doBeforeRetry(signal -> log.warn(
                "{} 실패, 재시도 {}회차. 복구 전까지 블랙리스트가 비어 있을 수 있음: {}",
                task, signal.totalRetries() + 1, signal.failure().getMessage()));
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
