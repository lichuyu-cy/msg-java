package cn.bitoffer.msgcenter.common.cache;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 轻量级进程内短 TTL 本地 L1 缓存（置于 Redis L2 缓存之前）
 * 专用于模板与两级配额这类“极高读、极低写”配置，消除高频发送链路上的重复 Redis RTT 与 JSON 反序列化开销；
 * 写路径通过 Cache-Aside 失效 Redis L2 + 立即淘汰本地 L1，并由 5s 短 TTL 保障多实例最终一致。
 */
public class LocalConfigCache<V> {

    private final ConcurrentHashMap<String, CacheEntry<V>> store = new ConcurrentHashMap<>();
    private final long ttlMillis;
    private final int maxSize;

    public LocalConfigCache(long ttlMillis, int maxSize) {
        this.ttlMillis = ttlMillis;
        this.maxSize = maxSize;
    }

    public CacheLookup<V> get(String key) {
        CacheEntry<V> entry = store.get(key);
        if (entry == null) {
            return CacheLookup.miss();
        }
        if (System.currentTimeMillis() > entry.expireAtMs) {
            store.remove(key, entry);
            return CacheLookup.miss();
        }
        return CacheLookup.hit(entry.value);
    }

    public void put(String key, V value) {
        if (store.size() >= maxSize && !store.containsKey(key)) {
            store.clear();
        }
        store.put(key, new CacheEntry<>(value, System.currentTimeMillis() + ttlMillis));
    }

    public void evict(String key) {
        if (key != null) {
            store.remove(key);
        }
    }

    private static final class CacheEntry<V> {
        private final V value;
        private final long expireAtMs;

        private CacheEntry(V value, long expireAtMs) {
            this.value = value;
            this.expireAtMs = expireAtMs;
        }
    }

    public static final class CacheLookup<V> {
        private final boolean hit;
        private final V value;

        private CacheLookup(boolean hit, V value) {
            this.hit = hit;
            this.value = value;
        }

        public static <V> CacheLookup<V> hit(V value) {
            return new CacheLookup<>(true, value);
        }

        public static <V> CacheLookup<V> miss() {
            return new CacheLookup<>(false, null);
        }

        public boolean isHit() {
            return hit;
        }

        public V getValue() {
            return value;
        }
    }
}
