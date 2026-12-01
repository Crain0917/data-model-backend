package com.datamodel.service;

import com.datamodel.common.crypto.AesGcmCipher;
import com.datamodel.config.DorisProperties;
import com.datamodel.domain.DataSourceEntity;
import com.datamodel.mapper.DataSourceMapper;
import com.datamodel.service.connector.JdbcUrlBuilder;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class DataSourceSameClusterTest {

    private final DataSourceService service = new DataSourceService(
            mock(DataSourceMapper.class),
            mock(AesGcmCipher.class),
            mock(SchemaCacheService.class),
            mock(JdbcUrlBuilder.class),
            dorisProperties());

    private static DorisProperties dorisProperties() {
        DorisProperties props = new DorisProperties();
        props.setHost("192.168.10.13");
        props.setQueryPort(9030);
        return props;
    }

    private static DataSourceEntity ds(String type, String host, Integer port) {
        DataSourceEntity entity = new DataSourceEntity();
        entity.setType(type);
        entity.setHost(host);
        entity.setPort(port);
        return entity;
    }

    @Test
    void sameHostAndQueryPortIsSameClusterIgnoringHostCaseAndSpaces() {
        assertTrue(service.isSameDorisCluster(ds("DORIS", " 192.168.10.13 ", 9030)));
        assertTrue(service.isSameDorisCluster(ds("doris", "192.168.10.13", 9030)));
    }

    @Test
    void differentPortOrHostOrTypeIsNotSameCluster() {
        assertFalse(service.isSameDorisCluster(ds("DORIS", "192.168.10.13", 9031)));
        assertFalse(service.isSameDorisCluster(ds("DORIS", "192.168.10.14", 9030)));
        assertFalse(service.isSameDorisCluster(ds("MYSQL", "192.168.10.13", 9030)));
        assertFalse(service.isSameDorisCluster(ds("DORIS", "192.168.10.13", null)));
        assertFalse(service.isSameDorisCluster((DataSourceEntity) null));
    }
}
