package com.flash;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class FlashEngine {
    
    private final MemTable mem;
    private final WalManager wal;
    
    private final CopyOnWriteArrayList<SSTableReader> readers = new CopyOnWriteArrayList<>();
    private final Compactor compactor = new Compactor();
    
    private final Object writeLock = new Object();

    public FlashEngine() {
        this.mem = new MemTable();
        this.wal = new WalManager();
        
        try {
            loadSSTables();
            wal.replay(mem);
        } catch (IOException e) {
            throw new RuntimeException("エンジン起動失敗", e);
        }
    }

    private void loadSSTables() throws IOException {
        if (!Files.exists(Config.SST_DIR)) return;

        try (Stream<Path> stream = Files.list(Config.SST_DIR)) {
            List<Path> files = stream
                .filter(p -> p.toString().endsWith(".sst"))
                .sorted(Comparator.comparing(Path::getFileName))
                .toList();

            for (Path p : files) {
                try {
                    readers.add(new SSTableReader(p));
                    log.info("Loaded SSTable: {}", p.getFileName());
                } catch (Exception e) {
                    log.error("SSTableロード失敗 (スキップ): {}", p, e);
                }
            }
        }
    }

    public void put(String key, byte[] val) {
        synchronized (writeLock) {
            wal.append(key, val);
            mem.put(key, val);

            if (mem.getUsage().get() > Config.MEMTABLE_THRESHOLD) {
                flush();
            }
        }
    }

    public byte[] get(String key) {
        byte[] v = mem.get(key);
        if (v != null) return v;

        var currentReaders = readers; 
        for (int i = currentReaders.size() - 1; i >= 0; i--) {
            SSTableReader r = currentReaders.get(i);
            v = r.get(key);
            if (v != null) return v;
        }

        return null;
    }

    public void flush() {
        synchronized (writeLock) {
            if (mem.isEmpty()) return;

            log.info("Flushing MemTable... (Usage: {} bytes)", mem.getUsage().get());
            
            SSTableBuilder builder = new SSTableBuilder();
            String filename = builder.flush(mem);
            
            if (filename != null) {
                try {
                    Path p = Config.SST_DIR.resolve(filename);
                    SSTableReader newReader = new SSTableReader(p);
                    
                    readers.add(newReader);
                    
                    mem.clear();
                    wal.clear();
                    
                } catch (IOException e) {
                    log.error("フラッシュ後の再ロードに失敗", e);
                }
            }
        }
    }

    public void forceCompaction() {
        List<SSTableReader> snapshot;
        
        synchronized (writeLock) {
            if (readers.size() < 2) {
                log.info("コンパクション対象が少なすぎるためスキップします");
                return;
            }
            snapshot = new ArrayList<>(readers);
        }

        compactor.compact(snapshot);

        synchronized (writeLock) {
        	

            readers.clear();
            try {
                loadSSTables();
            } catch (IOException e) {
                log.error("コンパクション後のリストリロードに失敗", e);
            }
        }
    }

    public void close() {
        flush();
        for (SSTableReader r : readers) {
            r.close();
        }
        wal.close();
    }
}