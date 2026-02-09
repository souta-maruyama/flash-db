package com.flash;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class Compactor {

    public void compact(List<SSTableReader> sources) {
        if (sources.isEmpty()) return;

        log.info("{} 個のファイルを対象にコンパクションを開始します...", sources.size());

        PriorityQueue<ScannerEntry> pq = new PriorityQueue<>((a, b) -> {
            int cmp = a.key.compareTo(b.key);
            if (cmp != 0) return cmp;
            return Integer.compare(b.fileIndex, a.fileIndex); 
        });

        List<SSTableScanner> scanners = new ArrayList<>();
        try {
            for (int i = 0; i < sources.size(); i++) {
                var scanner = new SSTableScanner(sources.get(i));
                scanners.add(scanner);
                if (scanner.hasNext()) {
                    var entry = scanner.next();
                    pq.add(new ScannerEntry(entry.getKey(), entry.getValue(), i, scanner));
                }
            }

            SSTableBuilder builder = new SSTableBuilder();
            
            String newFile = builder.flushIterator(new Iterator<>() {
                ScannerEntry nextItem = advance();

                @Override
                public boolean hasNext() {
                    return nextItem != null;
                }

                @Override
                public Map.Entry<String, byte[]> next() {
                    var ret = nextItem;
                    nextItem = advance();
                    return Map.entry(ret.key, ret.val);
                }

                private ScannerEntry advance() {
                    if (pq.isEmpty()) return null;

                    ScannerEntry top = pq.poll();
                    
                    if (top.scanner.hasNext()) {
                        var next = top.scanner.next();
                        pq.add(new ScannerEntry(next.getKey(), next.getValue(), top.fileIndex, top.scanner));
                    }

                    while (!pq.isEmpty() && pq.peek().key.equals(top.key)) {
                        ScannerEntry old = pq.poll();
                        if (old.scanner.hasNext()) {
                            var next = old.scanner.next();
                            pq.add(new ScannerEntry(next.getKey(), next.getValue(), old.fileIndex, old.scanner));
                        }
                    }
                    return top;
                }
            });

            if (newFile != null) {
                log.info("コンパクション完了。新ファイル: {}", newFile);
                
                for (SSTableReader r : sources) {
                    r.close(); 
                    try {
                        Files.deleteIfExists(r.getPath());
                    } catch (IOException e) {
                        log.warn("古いファイルの削除を保留 (使用中の可能性): {}", r.getPath());
                    }
                }
            }

        } catch (Exception e) {
            log.error("コンパクション失敗", e);
        } finally {
            scanners.forEach(SSTableScanner::close);
        }
    }

    @AllArgsConstructor
    private static class ScannerEntry {
        String key;
        byte[] val;
        int fileIndex;
        SSTableScanner scanner;
    }
}