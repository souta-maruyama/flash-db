package com.flash;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SSTableReader implements AutoCloseable {

    private final Path path;
    private final FileChannel channel;
    private BloomFilter<String> bloom;
    private final TreeMap<String, Long> sparseIndex = new TreeMap<>();
    
    private final AtomicInteger refCount = new AtomicInteger(1);
    private volatile boolean closeRequested = false;

    public SSTableReader(Path path) throws IOException {
        this.path = path;
        this.channel = FileChannel.open(path, StandardOpenOption.READ);
        try {
            init();
        } catch (Exception e) {
            closeResource(); 
            throw new IOException("SSTableロード失敗: " + path, e);
        }
    }

    private void init() throws IOException {
        long size = channel.size();
        if (size < 16) throw new IOException("ファイルサイズが不正です");

        ByteBuffer footer = ByteBuffer.allocate(16);
        channel.read(footer, size - 16);
        footer.flip();
        long bloomOffset = footer.getLong();
        long indexOffset = footer.getLong();

        channel.position(bloomOffset);
        this.bloom = BloomFilter.readFrom(
            Channels.newInputStream(channel),
            Funnels.stringFunnel(StandardCharsets.UTF_8)
        );

        loadIndex(indexOffset);
    }

    private void loadIndex(long offset) throws IOException {
        channel.position(offset);
        ByteBuffer buf = ByteBuffer.allocate(Config.WRITE_BUFFER_SIZE);
        
        buf.limit(4);
        if (channel.read(buf) < 4) return;
        buf.flip();
        int count = buf.getInt();
        buf.clear(); 
        for (int i = 0; i < count; i++) {
            if (buf.remaining() < 4) fillBuf(buf);
            int kLen = buf.getInt();

            if (buf.remaining() < kLen + 8) fillBuf(buf);
            
            byte[] keyBytes = new byte[kLen];
            buf.get(keyBytes);
            long recordOffset = buf.getLong();
            
            sparseIndex.put(new String(keyBytes, StandardCharsets.UTF_8), recordOffset);
        }
    }
    
    private void fillBuf(ByteBuffer buf) throws IOException {
        buf.compact();
        channel.read(buf);
        buf.flip();
    }

    public byte[] get(String key) {
        if (!bloom.mightContain(key)) return null;

        if (!tryIncRef()) return null;

        try {
            var floorEntry = sparseIndex.floorEntry(key);
            long offset = (floorEntry != null) ? floorEntry.getValue() : 0;
            
            return scanForValue(key, offset);
        } catch (IOException e) {
            log.error("SSTable読み込みエラー: {}", path, e);
            return null;
        } finally {
            decRef();
        }
    }

    private byte[] scanForValue(String key, long startOffset) throws IOException {
        long cursor = startOffset;
        ByteBuffer buf = ByteBuffer.allocate(4096);
        
        while (true) {
            buf.clear();
            int bytesRead = channel.read(buf, cursor);
            if (bytesRead == -1) break;
            buf.flip();

            while (buf.remaining() > 8) { 
                buf.mark();
                int kLen = buf.getInt();
                
                if (buf.remaining() < kLen) {
                    buf.reset();
                    break;
                }
                
                byte[] kBytes = new byte[kLen];
                buf.get(kBytes);
                String currentKey = new String(kBytes, StandardCharsets.UTF_8);
                
                if (buf.remaining() < 4) { buf.reset(); break; }
                int vLen = buf.getInt();
                
                if (buf.remaining() < vLen) { buf.reset(); break; }
                
                int cmp = currentKey.compareTo(key);
                if (cmp == 0) {
                    byte[] vBytes = new byte[vLen];
                    buf.get(vBytes);
                    return vBytes;
                } else if (cmp > 0) {
                    return null;
                }
                
                int skip = vLen; 
                int newPos = buf.position() + skip;
                buf.position(newPos);
            }
            
            int consumed = buf.position();
            if (consumed == 0) break; 
            cursor += consumed;
        }
        return null;
    }

    public Path getPath() {
        return path;
    }


    public boolean tryIncRef() {
        while (true) {
            int current = refCount.get();
            if (current <= 0) return false; 
            if (refCount.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    public void decRef() {
        int current = refCount.decrementAndGet();
        if (current == 0 && closeRequested) {
            closeResource();
        }
    }

    @Override
    public void close() {
        closeRequested = true;
        decRef();
    }

    private void closeResource() {
        try {
            if (channel.isOpen()) channel.close();
        } catch (IOException e) {
            log.warn("チャネルのクローズに失敗: {}", path, e);
        }
    }
}