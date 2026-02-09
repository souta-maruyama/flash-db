package com.flash;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.StandardOpenOption;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SSTableScanner implements Iterator<Map.Entry<String, byte[]>>, AutoCloseable {

    private final FileChannel channel;
    private final long dataEndOffset;
    private final ByteBuffer buf;
    
    private Map.Entry<String, byte[]> nextEntry;

    public SSTableScanner(SSTableReader reader) throws IOException {
        this.channel = FileChannel.open(reader.getPath(), StandardOpenOption.READ);
        
        long size = channel.size();
        if (size < 16) {
            this.dataEndOffset = 0;
        } else {
            ByteBuffer footer = ByteBuffer.allocate(16);
            channel.read(footer, size - 16);
            footer.flip();
            this.dataEndOffset = footer.getLong(); 
        }

        this.buf = ByteBuffer.allocate(Config.WRITE_BUFFER_SIZE);
        this.channel.position(0);
        
        fillBuffer();
        advance();
    }

    private void fillBuffer() throws IOException {
        buf.compact();
        channel.read(buf);
        buf.flip();
    }

    private void advance() {
        try {
            long pos = channel.position() - buf.remaining();
            if (pos >= dataEndOffset && !buf.hasRemaining()) {
                nextEntry = null;
                return;
            }

            if (buf.remaining() < 8) fillBuffer();
            if (!buf.hasRemaining()) {
                nextEntry = null;
                return;
            }

            int kLen = buf.getInt();
            if (buf.remaining() < kLen) fillBuffer();
            
            byte[] kBytes = new byte[kLen];
            buf.get(kBytes);

            if (buf.remaining() < 4) fillBuffer();
            int vLen = buf.getInt();
            
            if (buf.remaining() < vLen) fillBuffer(); 
            
            byte[] vBytes = new byte[vLen];
            buf.get(vBytes);

            String key = new String(kBytes, StandardCharsets.UTF_8);
            nextEntry = Map.entry(key, vBytes);

        } catch (IOException e) {
            log.error("スキャン中にエラー発生", e);
            nextEntry = null;
            close();
        }
    }

    @Override
    public boolean hasNext() {
        return nextEntry != null;
    }

    @Override
    public Map.Entry<String, byte[]> next() {
        if (nextEntry == null) throw new NoSuchElementException();
        var current = nextEntry;
        advance();
        return current;
    }

    @Override
    public void close() {
        try {
            if (channel.isOpen()) channel.close();
        } catch (IOException e) {
        }
    }
}