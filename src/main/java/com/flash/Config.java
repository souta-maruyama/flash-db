package com.flash;

import java.nio.file.Path;
import java.nio.file.Paths;

public class Config {
    public static final String ROOT_DIR_STR = System.getProperty("flash.data.dir", "./data");
    public static final Path ROOT_DIR = Paths.get(ROOT_DIR_STR);
    public static final Path WAL_DIR = ROOT_DIR.resolve("wal");
    public static final Path SST_DIR = ROOT_DIR.resolve("sstables");

    public static final String WAL_FILE_NAME = "current.wal";

    public static final long MEMTABLE_THRESHOLD = 64 * 1024 * 1024; 
    public static final int SPARSE_INDEX_INTERVAL = 4 * 1024;
    
    public static final int BLOOM_EXPECTED_INSERTIONS = 1_000_000;
    public static final double BLOOM_FPP = 0.01;

    public static final int WRITE_BUFFER_SIZE = 64 * 1024;

    private Config() {}
}