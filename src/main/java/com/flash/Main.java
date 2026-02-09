package com.flash;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class Main {
    public static void main(String[] args) {
        int port = 8080;
        if (args.length > 0) {
            try {
                port = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                log.warn("不正なポート指定。デフォルトの {} を使用。", port);
            }
        }

        try {
            var server = new FlashServer(port);
            server.start();
            
        } catch (Exception e) {
            log.error("FlashDBの起動に失敗しました", e);
            System.exit(1);
        }
    }
}