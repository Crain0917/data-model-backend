package com.datamodel.service.export;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;

class Crc32FilterInputStreamTest {

    @Test
    void computesStandardCrc32WhileReading() throws IOException {
        byte[] data = "123456789".getBytes(StandardCharsets.US_ASCII);
        try (Crc32FilterInputStream input = new Crc32FilterInputStream(new ByteArrayInputStream(data))) {
            byte[] buffer = new byte[4];
            while (input.read(buffer) != -1) {
                // drain
            }
            assertEquals("CBF43926", input.getHexValue());
        }
    }

    @Test
    void skipStillCountsBytesIntoChecksum() throws IOException {
        byte[] data = "123456789".getBytes(StandardCharsets.US_ASCII);
        try (Crc32FilterInputStream input = new Crc32FilterInputStream(new ByteArrayInputStream(data))) {
            assertEquals(3, input.skip(3));
            byte[] rest = input.readAllBytes();
            assertEquals(6, rest.length);
            assertEquals("CBF43926", input.getHexValue());
        }
    }

    @Test
    void newInstanceStartsWithCleanStatePerShard() throws IOException {
        byte[] first = "abc".getBytes(StandardCharsets.US_ASCII);
        byte[] second = "abc".getBytes(StandardCharsets.US_ASCII);
        long firstCrc;
        try (Crc32FilterInputStream input = new Crc32FilterInputStream(new ByteArrayInputStream(first))) {
            input.readAllBytes();
            firstCrc = input.getValue();
        }
        try (Crc32FilterInputStream input = new Crc32FilterInputStream(new ByteArrayInputStream(second))) {
            input.readAllBytes();
            assertEquals(firstCrc, input.getValue());
        }
    }
}
