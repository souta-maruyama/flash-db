package com.flash;

import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

import lombok.Getter;

public class MemTable implements Iterable<Map.Entry<String, byte[]>> {
    
    private final ConcurrentSkipListMap<String, byte[]> map = new ConcurrentSkipListMap<>();
    
    @Getter
    private final AtomicLong usage = new AtomicLong(0);

    public void put(String key, byte[] val) {
        byte[] oldVal = map.put(key, val);
        
        long delta = key.length() + val.length;
        if (oldVal != null) {
            delta -= oldVal.length;
        }
        usage.addAndGet(delta);
    }

    public byte[] get(String key) {
        return map.get(key);
    }

    public boolean isEmpty() {
        return map.isEmpty();
    }

    public void clear() {
        map.clear();
        usage.set(0);
    }

    @Override
    public Iterator<Map.Entry<String, byte[]>> iterator() {
        return map.entrySet().iterator();
    }
}