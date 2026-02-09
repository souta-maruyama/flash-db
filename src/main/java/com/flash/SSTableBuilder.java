package com.flash;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SSTableBuilder {


    public String flush(MemTable mem) {
        return flushIterator(mem.iterator());
    }

    public String flushIterator(Iterator<Map.Entry<String, byte[]>> iter) {
        long ts = System.currentTimeMillis();
        String filename = ts + ".sst";
        Path path = Config.SST_DIR.resolve(filename);

        try {
            if (!Files.exists(Config.SST_DIR)) {
                Files.createDirectories(Config.SST_DIR);
            }

            var bloom = BloomFilter.create(
                Funnels.stringFunnel(StandardCharsets.UTF_8),
                Config.BLOOM_EXPECTED_INSERTIONS,
                Config.BLOOM_FPP
            );

            List<IndexEntry> index = new ArrayList<>();

            try (FileChannel channel = FileChannel.open(path, 
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
                
                long currentOffset = 0;
                long lastIndexOffset = 0;
                
                while (iter.hasNext()) {
                    var entry = iter.next();
                    String key = entry.getKey();
                    byte[] val = entry.getValue();
                    byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);

                    bloom.put(key);

                    if (currentOffset == 0 || (currentOffset - lastIndexOffset) >= Config.SPARSE_INDEX_INTERVAL) {
                        index.add(new IndexEntry(key, currentOffset));
                        lastIndexOffset = currentOffset;
                    }

                    int recordSize = 4 + keyBytes.length + 4 + val.length;
                    
                    ByteBuffer recBuf = ByteBuffer.allocate(recordSize);
                    recBuf.putInt(keyBytes.length);
                    recBuf.put(keyBytes);
                    recBuf.putInt(val.length);
                    recBuf.put(val);
                    recBuf.flip();
                    
                    while (recBuf.hasRemaining()) {
                        channel.write(recBuf);
                    }
                    
                    currentOffset += recordSize;
                }

                long bloomOffset = channel.position();
                try (OutputStream os = Channels.newOutputStream(channel)) {
                    bloom.writeTo(os);
                }
                
                long indexOffset = channel.position();
                
                ByteBuffer countBuf = ByteBuffer.allocate(4);
                countBuf.putInt(index.size());
                countBuf.flip();
                channel.write(countBuf);

                ByteBuffer idxBuf = ByteBuffer.allocate(64 * 1024); 
                for (IndexEntry e : index) {
                    byte[] k = e.key.getBytes(StandardCharsets.UTF_8);
                    
                    if (idxBuf.remaining() < 4 + k.length + 8) {
                        idxBuf.flip();
                        channel.write(idxBuf);
                        idxBuf.clear();
                    }
                    
                    idxBuf.putInt(k.length);
                    idxBuf.put(k);
                    idxBuf.putLong(e.offset);
                }
                idxBuf.flip();
                channel.write(idxBuf);

                ByteBuffer footer = ByteBuffer.allocate(16);
                footer.putLong(bloomOffset);
                footer.putLong(indexOffset);
                footer.flip();
                channel.write(footer);

                channel.force(true); 
                log.info("SSTable作成完了: {} (Size: {} bytes)", filename, channel.size());
                return filename;
            }

        } catch (IOException e) {
            log.error("SSTable書き出し失敗", e);
            return null;
        }
    }

    private record IndexEntry(String key, long offset) {}
}