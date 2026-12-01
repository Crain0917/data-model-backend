package com.datamodel.service.doris;

import com.datamodel.common.BizException;
import com.datamodel.config.DorisProperties;
import com.datamodel.dto.ColumnInfo;
import com.datamodel.service.connector.JdbcConnector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * D1 回归：Source 拖动字段后的顺序必须用于 Doris src 建表列顺序。
 */
class SourceSyncServiceChooseColumnsTest {

    private SourceSyncService service;
    private Method chooseColumns;

    @BeforeEach
    void setUp() throws Exception {
        service = new SourceSyncService(mock(DorisProperties.class), mock(DorisClient.class),
                mock(JdbcConnector.class), mock(TypeMappingRegistry.class),
                mock(DorisNameSanitizer.class), mock(DorisRegistryRepository.class),
                mock(SourceTableNameService.class));
        chooseColumns = SourceSyncService.class.getDeclaredMethod(
                "chooseColumns", List.class, List.class);
        chooseColumns.setAccessible(true);
    }

    @Test
    void followsSelectedOrderInsteadOfSourcePhysicalOrder() throws Exception {
        List<ColumnInfo> all = Arrays.asList(
                col("order_id"), col("user_id"), col("amt"),
                col("status"), col("city"), col("remark"), col("ts"));
        List<String> selected = Arrays.asList(
                "user_id", "amt", "status", "order_id", "city", "remark", "ts");

        assertEquals(selected, names(invoke(all, selected)));
    }

    @Test
    void ignoresSourceOrderForAnySelection() throws Exception {
        List<ColumnInfo> all = Arrays.asList(col("a"), col("b"), col("c"));
        List<String> selected = Arrays.asList("c", "a");

        assertEquals(selected, names(invoke(all, selected)));
    }

    @Test
    void keepsFirstOccurrenceWhenSelectedContainsDuplicates() throws Exception {
        List<ColumnInfo> all = Arrays.asList(col("a"), col("b"));
        List<String> selected = Arrays.asList("b", "a", "b");

        assertEquals(Arrays.asList("b", "a"), names(invoke(all, selected)));
    }

    @Test
    void returnsAllColumnsWhenSelectionEmpty() throws Exception {
        List<ColumnInfo> all = Arrays.asList(col("a"), col("b"));

        assertSame(all, invoke(all, null));
        assertSame(all, invoke(all, List.of()));
    }

    @Test
    void reportsMissingFieldsInSelectionOrder() throws Exception {
        List<ColumnInfo> all = Arrays.asList(col("a"), col("b"));

        BizException e = assertThrows(BizException.class,
                () -> invoke(all, Arrays.asList("b", "missing2", "missing1")));

        assertTrue(e.getMessage().contains("missing2"));
        assertTrue(e.getMessage().contains("missing1"));
        assertTrue(!e.getMessage().contains("a"), e.getMessage());
    }

    @SuppressWarnings("unchecked")
    private List<ColumnInfo> invoke(List<ColumnInfo> all, List<String> selected) {
        try {
            return (List<ColumnInfo>) chooseColumns.invoke(service, all, selected);
        } catch (java.lang.reflect.InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException) {
                throw (RuntimeException) e.getCause();
            }
            throw new IllegalStateException(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<String> names(List<ColumnInfo> columns) {
        return columns.stream().map(ColumnInfo::getName).collect(Collectors.toList());
    }

    private static ColumnInfo col(String name) {
        return new ColumnInfo(name, "VARCHAR");
    }
}
