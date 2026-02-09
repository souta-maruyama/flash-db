package com.flash;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class WalManager implements AutoCloseable {

    private final FileChannel channel;

    public WalManager() {
        try {
            if (!Files.exists(Config.WAL_DIR)) {
                Files.createDirectories(Config.WAL_DIR);
            }
            this.channel = FileChannel.open(
                Config.WAL_DIR.resolve(Config.WAL_FILE_NAME),
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.READ
            );
        } catch (IOException e) {
            throw new RuntimeException("WALの初期化エラー", e);
        }
    }

    public synchronized void append(String key, byte[] val) {
        try {
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            int totalSize = 4 + keyBytes.length + 4 + val.length;

            ByteBuffer buf = ByteBuffer.allocate(totalSize);
            buf.putInt(keyBytes.length);
            buf.put(keyBytes);
            buf.putInt(val.length);
            buf.put(val);
            buf.flip();

            channel.position(channel.size());
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
            

        } catch (IOException e) {
            log.error("WALへの書き込み失敗", e);
            throw new RuntimeException("WAL Write Error", e);
        }
    }

    public void replay(MemTable mem) {
        try {
            if (channel.size() == 0) return;

            log.info("WALリプレイ開始");
            channel.position(0);

            ByteBuffer header = ByteBuffer.allocate(8); 
            int loaded = 0;
            long validPos = 0;

            while (true) {
                header.clear().limit(4);
                if (!readFull(header)) break; 
                header.flip();
                int kLen = header.getInt();

                if (kLen <= 0 || kLen > 1024 * 1024) { 
                    log.warn("破損エントリ検出。リプレイ中断。", kLen);
                    break;
                }

                ByteBuffer kBuf = ByteBuffer.allocate(kLen);
                if (!readFull(kBuf)) {
                    log.warn("Key読み込み中に予期せぬEOFを検出。ここで打ち切り。");
                    break;
                }
                String key = new String(kBuf.array(), StandardCharsets.UTF_8);

                header.clear().limit(4);
                if (!readFull(header)) {
                    log.warn("Value長読み込み中に予期せぬEOFを検出。");
                    break;
                }
                header.flip();
                int vLen = header.getInt();

                if (vLen < 0) {
                    log.warn("不正なValue長を検出: {}", vLen);
                    break;
                }

                ByteBuffer vBuf = ByteBuffer.allocate(vLen);
                if (!readFull(vBuf)) {
                    log.warn("Value読み込み中に予期せぬEOFを検出。");
                    break;
                }
                
                mem.put(key, vBuf.array());
                validPos = channel.position();
                loaded++;
            }

            if (validPos < channel.size()) {
                log.info("不完全データを切り捨て (Size: {} -> {})", channel.size(), validPos);
                channel.truncate(validPos);
                channel.force(true);
            }

            log.info("WALリプレイ完了。{} 件のエントリを復元しました。", loaded);

        } catch (IOException e) {
            log.error("WALリプレイ中に致命的なエラー", e);
            throw new RuntimeException(e);
        }
    }

    private boolean readFull(ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            int n = channel.read(buf);
            if (n < 0) return false;
        }
        return true;
    }

    public void clear() {
        try {
            channel.truncate(0);
            channel.force(true);
        } catch (IOException e) {
            log.error("WALのクリアに失敗", e);
        }
    }

    @Override
    public void close() {
        try {
            if (channel.isOpen()) channel.close();
        } catch (IOException e) {
            log.warn("WALチャネルのクローズ中にエラー", e);
        }
    }
}