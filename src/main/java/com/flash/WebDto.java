package com.flash;

import java.util.Base64;

public class WebDto {

    public record PutRequest(String key, String value) {}

    public record GetResponse(String key, String val, long ts) {
        public static GetResponse of(String key, byte[] data) {
            String encoded = (data != null) ? Base64.getEncoder().encodeToString(data) : null;
            return new GetResponse(key, encoded, System.currentTimeMillis());
        }
    }

    public record ErrorResponse(String error) {}
    public record StatusResponse(String status) {}
}