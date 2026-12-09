package com.datamodel.service.connector;

import com.datamodel.domain.DataSourceEntity;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class SourceSchemaResolverTest {

    private static DataSourceEntity ds(String type, String defaultDb, String username) {
        DataSourceEntity ds = new DataSourceEntity();
        ds.setType(type);
        ds.setDefaultDb(defaultDb);
        ds.setUsername(username);
        return ds;
    }

    @Test
    void oraclePrefersExplicitExtraSchema() {
        DataSourceEntity ds = ds("ORACLE", "ORCLPDB1", "scott");
        ds.setExtraParams("{\"schema\":\"APP\"}");

        assertEquals("APP", SourceSchemaResolver.resolve(ds));
    }

    @Test
    void oracleFallsBackToUppercaseUsernameNotServiceName() {
        DataSourceEntity ds = ds("ORACLE", "ORCLPDB1", "scott");

        assertEquals("SCOTT", SourceSchemaResolver.resolve(ds));
    }

    @Test
    void oracleTrimsUsername() {
        assertEquals("SCOTT", SourceSchemaResolver.resolve(ds("oracle", "svc", " scott ")));
    }

    @Test
    void oracleInvalidExtraParamsFallsBackToUsername() {
        DataSourceEntity ds = ds("ORACLE", "ORCLPDB1", "scott");
        ds.setExtraParams("{not-json");

        assertEquals("SCOTT", SourceSchemaResolver.resolve(ds));
    }

    @Test
    void oracleMissingUsernameHasNoSchema() {
        assertNull(SourceSchemaResolver.resolve(ds("ORACLE", "ORCLPDB1", null)));
    }

    @Test
    void nonOracleKeepsDefaultDb() {
        assertEquals("demo", SourceSchemaResolver.resolve(ds("MYSQL", "demo", "root")));
        assertEquals("ds1", SourceSchemaResolver.resolve(ds("DM8", "ds1", "SYSDBA")));
    }
}
