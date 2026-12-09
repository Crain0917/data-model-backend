package com.datamodel.service.doris;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Doris 2.1.10 的 LIKE 不支持 ESCAPE 子句：带前缀查询表名时不能拼 ESCAPE，
 * 同时必须仍然转义前缀里的 _ 和 %，否则会误匹配。
 */
class DorisClientPrefixSqlTest {

    @Test
    void prefixSqlDoesNotUseEscapeClause() {
        String sql = DorisClient.listTablesWithPrefixSql();

        assertFalse(sql.toUpperCase().contains("ESCAPE"), sql);
        assertEquals("SELECT table_name FROM information_schema.tables"
                + " WHERE table_schema = ? AND table_name LIKE ? ORDER BY table_name", sql);
    }

    @Test
    void likePrefixEscapesUnderscoreAndPercent() {
        assertEquals("dm\\_mid\\_10%", DorisClient.likePrefix("dm_mid_10"));
        assertEquals("a\\%b%", DorisClient.likePrefix("a%b"));
        assertEquals("plain%", DorisClient.likePrefix("plain"));
    }

    @Test
    void likePrefixEscapesBackslashFirst() {
        assertEquals("a\\\\b%", DorisClient.likePrefix("a\\b"));
    }
}
