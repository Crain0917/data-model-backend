package com.datamodel.service.connector;

import com.datamodel.config.AppProperties;
import com.datamodel.domain.DataSourceEntity;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcUrlBuilderTest {

    private final JdbcUrlBuilder builder = new JdbcUrlBuilder(new AppProperties());

    private static DataSourceEntity ds(String type) {
        DataSourceEntity ds = new DataSourceEntity();
        ds.setType(type);
        ds.setHost("192.168.10.13");
        ds.setPort(1521);
        ds.setDefaultDb("ORCLPDB1");
        ds.setUsername("scott");
        ds.setPasswordEnc("not-used");
        return ds;
    }

    @Test
    void mysqlKeepsCursorFetchDefaults() {
        DataSourceEntity ds = ds("MYSQL");
        ds.setPort(3306);
        ds.setDefaultDb("demo");
        String url = builder.build(ds);

        assertTrue(url.startsWith("jdbc:mysql://192.168.10.13:3306/demo?"));
        assertTrue(url.contains("useCursorFetch=true"));
        assertTrue(url.contains("defaultFetchSize=1000"));
    }

    @Test
    void dorisOmitsCursorFetchDefaults() {
        DataSourceEntity ds = ds("DORIS");
        ds.setPort(9030);
        ds.setDefaultDb("data_model");
        String url = builder.build(ds);

        assertTrue(url.startsWith("jdbc:mysql://192.168.10.13:9030/data_model?"));
        assertFalse(url.contains("useCursorFetch"));
        assertFalse(url.contains("defaultFetchSize"));
    }

    @Test
    void dorisExtraParamsCanExplicitlyEnableCursorFetch() {
        DataSourceEntity ds = ds("DORIS");
        ds.setPort(9030);
        ds.setDefaultDb("data_model");
        ds.setExtraParams("{\"useCursorFetch\":\"true\",\"defaultFetchSize\":\"500\"}");

        String url = builder.build(ds);

        assertTrue(url.contains("useCursorFetch=true"));
        assertTrue(url.contains("defaultFetchSize=500"));
    }

    @Test
    void dorisHttpPortIsNotPartOfMysqlUrl() {
        DataSourceEntity ds = ds("DORIS");
        ds.setPort(9030);
        ds.setDefaultDb("data_model");
        ds.setExtraParams("{\"httpPort\":8040}");

        assertFalse(builder.build(ds).contains("httpPort"));
    }

    @Test
    void oracleUsesServiceNameThinUrlAndDropsBusinessSchemaParam() {
        DataSourceEntity ds = ds("ORACLE");
        ds.setExtraParams("{\"schema\":\"APP\",\"oracle.net.CONNECT_TIMEOUT\":\"5000\"}");

        String url = builder.build(ds);

        assertEquals("jdbc:oracle:thin:@//192.168.10.13:1521/ORCLPDB1"
                + "?oracle.net.CONNECT_TIMEOUT=5000", url);
        assertFalse(url.contains("schema="));
        assertFalse(url.contains("password"));
    }

    @Test
    void oracleUrlWithoutExtraParamsHasNoQueryString() {
        assertEquals("jdbc:oracle:thin:@//192.168.10.13:1521/ORCLPDB1",
                builder.build(ds("ORACLE")));
    }

    @Test
    void driverResolverKnowsOracle() {
        assertEquals("oracle.jdbc.OracleDriver", DriverResolver.driverClass("ORACLE"));
        assertEquals("oracle.jdbc.OracleDriver", DriverResolver.driverClass("oracle"));
    }
}
