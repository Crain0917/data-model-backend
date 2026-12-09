package com.datamodel.service.connector;

import com.datamodel.config.AppProperties;
import com.datamodel.domain.DataSourceEntity;
import com.datamodel.dto.ColumnInfo;
import com.datamodel.dto.TableInfo;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 没有现网 Oracle 时，用 H2 Oracle 模式验证 JdbcConnector 的 Oracle 分支：
 * 走 DatabaseMetaData（不是 MySQL 的 SHOW TABLES），schema 取 username 大写而非 service_name。
 */
class JdbcConnectorOracleMetadataTest {

    private static final JdbcConnector connector = new JdbcConnector(
            new JdbcUrlBuilder(new AppProperties()), new AppProperties());
    private static Connection connection;

    @BeforeAll
    static void setUp() throws Exception {
        connection = DriverManager.getConnection(
                "jdbc:h2:mem:oracle_meta;MODE=Oracle;DB_CLOSE_DELAY=-1", "sa", "");
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE ORDERS("
                    + "ID NUMBER(10), NAME VARCHAR2(50), CREATED DATE)");
        }
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
    }

    private static DataSourceEntity oracleDataSource() {
        DataSourceEntity ds = new DataSourceEntity();
        ds.setType("ORACLE");
        ds.setHost("127.0.0.1");
        ds.setPort(1521);
        ds.setDefaultDb("ORCLPDB1");
        ds.setUsername("sa");
        return ds;
    }

    @Test
    void listTablesUsesMetadataAndNotServiceNameAsSchema() throws Exception {
        List<TableInfo> tables = connector.listTables(connection, oracleDataSource());

        assertTrue(tables.stream().anyMatch(t -> "ORDERS".equalsIgnoreCase(t.getTableName())),
                "应通过 DatabaseMetaData 找到 ORDERS，实际：" + tables.stream()
                        .map(TableInfo::getTableName).toList());
    }

    @Test
    void listColumnsFindsColumns() throws Exception {
        List<ColumnInfo> columns = connector.listColumns(connection, oracleDataSource(), "ORDERS");

        List<String> names = columns.stream().map(ColumnInfo::getName).toList();
        assertTrue(names.stream().anyMatch("ID"::equalsIgnoreCase), "actual=" + names);
        assertTrue(names.stream().anyMatch("NAME"::equalsIgnoreCase), "actual=" + names);
    }

    @Test
    void tableExistsAndDescribeColumnsUseResolvedSchema() throws Exception {
        DataSourceEntity ds = oracleDataSource();

        assertTrue(connector.tableExists(connection, ds, "ORDERS"));
        List<ColumnInfo> described = connector.describeColumns(connection, ds, "ORDERS");
        assertTrue(described.size() >= 3, "actual=" + described.size());
    }
}
