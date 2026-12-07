package com.datamodel.service.doris;

import com.datamodel.config.DorisProperties;
import com.datamodel.dto.ColumnInfo;
import com.datamodel.service.connector.JdbcConnector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** dm_src 副本表也要把源表列注释写进 Doris 建表语句，并纳入结构指纹。 */
class SourceSyncServiceDdlCommentTest {

    private static final String TABLE = "dm_src_109_qa_orders_abc123";

    private DorisClient dorisClient;
    private TypeMappingRegistry typeMappingRegistry;
    private SourceSyncService service;

    @BeforeEach
    void setUp() {
        dorisClient = mock(DorisClient.class);
        typeMappingRegistry = mock(TypeMappingRegistry.class);
        when(dorisClient.qualified(TABLE)).thenReturn("data_model." + TABLE);
        service = new SourceSyncService(mock(DorisProperties.class), dorisClient,
                mock(JdbcConnector.class), typeMappingRegistry,
                new DorisNameSanitizer(), mock(DorisRegistryRepository.class),
                mock(SourceTableNameService.class));
    }

    @Test
    void createDdlCarriesChineseCommentAndSkipsHiddenRowid() {
        when(dorisClient.tableExists(TABLE)).thenReturn(false);

        service.prepareTarget(TABLE, "fp", Arrays.asList(
                new SourceSyncService.TargetColumn("order_id", "order_id", "BIGINT", null, "订单编号"),
                new SourceSyncService.TargetColumn("amount", "amount", "DECIMAL(18,2)", null, "订单金额")));

        String ddl = capturedDdl();
        assertTrue(ddl.contains("`order_id` BIGINT NULL COMMENT '订单编号'"), ddl);
        assertTrue(ddl.contains("`amount` DECIMAL(18,2) NULL COMMENT '订单金额'"), ddl);
        assertFalse(ddl.contains("`__dm_rowid` BIGINT NOT NULL COMMENT"), ddl);
    }

    @Test
    void commentEscapesBackslashThenQuoteLikeMaterialize() {
        when(dorisClient.tableExists(TABLE)).thenReturn(false);

        service.prepareTarget(TABLE, "fp", Collections.singletonList(
                new SourceSyncService.TargetColumn("remark", "remark", "STRING", null, "O'Brien\\path")));

        String ddl = capturedDdl();
        assertTrue(ddl.contains("COMMENT 'O''Brien\\\\path'"), ddl);
    }

    @Test
    void fingerprintChangesWhenOnlyCommentChanges() throws Exception {
        List<SourceSyncService.TargetColumn> before = Collections.singletonList(
                new SourceSyncService.TargetColumn("order_id", "order_id", "BIGINT", null, "订单编号"));
        List<SourceSyncService.TargetColumn> after = Collections.singletonList(
                new SourceSyncService.TargetColumn("order_id", "order_id", "BIGINT", null, "订单流水号"));

        assertNotEquals(fingerprint(before), fingerprint(after));
    }

    @Test
    void missingCommentFallsBackToTargetName() throws Exception {
        when(typeMappingRegistry.map(anyString(), anyString())).thenReturn(TypeMapping.of("VARCHAR"));

        List<SourceSyncService.TargetColumn> targets = mapColumns(Arrays.asList(
                new ColumnInfo("order_id", "VARCHAR"),
                new ColumnInfo("remark", "VARCHAR", "varchar", "  "),
                new ColumnInfo("city", "VARCHAR", "varchar", "城市")));

        assertEquals("order_id", targets.get(0).comment);
        assertEquals("remark", targets.get(1).comment);
        assertEquals("城市", targets.get(2).comment);
    }

    private String capturedDdl() {
        ArgumentCaptor<String> ddl = ArgumentCaptor.forClass(String.class);
        verify(dorisClient).createTable(ddl.capture(), eq(TABLE));
        return ddl.getValue();
    }

    @SuppressWarnings("unchecked")
    private List<SourceSyncService.TargetColumn> mapColumns(List<ColumnInfo> columns) throws Exception {
        Method method = SourceSyncService.class.getDeclaredMethod(
                "mapColumns", String.class, List.class);
        method.setAccessible(true);
        return (List<SourceSyncService.TargetColumn>) method.invoke(service, "MYSQL", columns);
    }

    @SuppressWarnings("unchecked")
    private static String fingerprint(List<SourceSyncService.TargetColumn> columns) throws Exception {
        Method method = SourceSyncService.class.getDeclaredMethod("fingerprint", List.class);
        method.setAccessible(true);
        return (String) method.invoke(null, columns);
    }
}
