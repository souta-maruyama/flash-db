package com.flash;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.javalin.Javalin;
import io.javalin.http.Context;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class FlashServer {

    private final int port;
    private final FlashEngine engine;
    private final ObjectMapper mapper;

    public FlashServer(int port) {
        this.port = port;
        this.mapper = new ObjectMapper();
        this.engine = new FlashEngine();
    }

    public void start() {
        Javalin app = Javalin.create(config -> {
            config.showJavalinBanner = false;
            config.http.defaultContentType = "application/json";
        }).start(port);

        log.info("FlashDB Server started on port {}", port);

        app.get("/get/{key}", this::handleGet);
        app.post("/set", this::handleSet);
        app.post("/compact", this::handleCompact);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("シャットダウン開始");
            app.stop();
            engine.close();
            log.info("Bye.");
        }));
    }

    private void handleGet(Context ctx) {
        String key = ctx.pathParam("key");
        byte[] val = engine.get(key);

        if (val == null) {
            ctx.status(404).json(new WebDto.ErrorResponse("Key not found"));
            return;
        }
        ctx.json(WebDto.GetResponse.of(key, val));
    }

    private void handleSet(Context ctx) {
        try {
            var req = mapper.readValue(ctx.body(), WebDto.PutRequest.class);
            if (req.key() == null || req.key().isEmpty()) {
                ctx.status(400).json(new WebDto.ErrorResponse("Key is required"));
                return;
            }

            byte[] bytes = (req.value() != null) 
                ? req.value().getBytes(StandardCharsets.UTF_8) 
                : new byte[0];

            engine.put(req.key(), bytes);
            ctx.json(new WebDto.StatusResponse("ok"));

        } catch (Exception e) {
            log.error("PUT処理エラー", e);
            ctx.status(500).json(new WebDto.ErrorResponse(e.getMessage()));
        }
    }

    private void handleCompact(Context ctx) {
        CompletableFuture.runAsync(engine::forceCompaction);
        ctx.json(new WebDto.StatusResponse("compaction_triggered"));
    }
}