package com.jwteeba.bluesky_kafka;

import java.util.List;

public interface BatchWriter {
    Checkpoint recover() throws Exception;

    void write(List<PostEvent> events, Checkpoint checkpoint) throws Exception;
}
