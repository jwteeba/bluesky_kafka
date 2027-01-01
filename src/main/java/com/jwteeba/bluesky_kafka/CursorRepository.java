package com.jwteeba.bluesky_kafka;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Instant;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;

@Repository
public class CursorRepository {
    private final Path path;

    public CursorRepository(@Value("${stream.checkpoint}") String path) {
        this.path = Path.of(path).toAbsolutePath();
    }

    public long checkpointAgeSeconds() {
        try {
            if (!Files.exists(path))
                return -1;
            FileTime modified = Files.getLastModifiedTime(path);
            return (Instant.now().toEpochMilli() - modified.toMillis()) / 1000;
        } catch (IOException e) {
            return -1;
        }
    }

    public long load() throws IOException {
        if (!Files.exists(path))
            return 0;
        long cursor = Long.parseLong(Files.readString(path).trim());
        if (cursor <= 0)
            throw new IOException("Invalid checkpoint: " + path);
        return cursor;
    }

    public void save(long cursor) throws IOException {
        Files.createDirectories(path.getParent());
        Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
        try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer bytes = StandardCharsets.UTF_8.encode(Long.toString(cursor));
            while (bytes.hasRemaining())
                channel.write(bytes);
            channel.force(true);
        }
        Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        try (FileChannel dir = FileChannel.open(path.getParent(), StandardOpenOption.READ)) {
            dir.force(true);
        }
    }
}
