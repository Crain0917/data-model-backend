package com.datamodel.service.doris;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DorisVersionServiceTest {

    @Test
    void parseReadsVersionFromVersionComment() {
        assertEquals(new DorisVersionService.Version(2, 1, 10),
                DorisVersionService.parse("doris-2.1.10-rc02"));
        assertEquals(new DorisVersionService.Version(4, 1, 3),
                DorisVersionService.parse("doris-4.1.3-rc02"));
        assertEquals(new DorisVersionService.Version(2, 1, 0),
                DorisVersionService.parse("Apache Doris 2.1"));
    }

    @Test
    void parseReturnsNullWhenVersionIsAbsent() {
        assertNull(DorisVersionService.parse(null));
        assertNull(DorisVersionService.parse("unknown"));
    }

    @Test
    void isBefore4FollowsDetectedMajorVersion() {
        assertTrue(service(new DorisVersionService.Version(2, 1, 10)).isBefore4());
        assertFalse(service(new DorisVersionService.Version(4, 1, 3)).isBefore4());
        assertFalse(service(null).isBefore4());
    }

    private static DorisVersionService service(DorisVersionService.Version version) {
        return new DorisVersionService(null) {
            @Override
            public DorisVersionService.Version current() {
                return version;
            }
        };
    }
}
