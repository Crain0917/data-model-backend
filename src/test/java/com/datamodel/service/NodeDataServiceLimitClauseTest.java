package com.datamodel.service;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NodeDataServiceLimitClauseTest {

    @Test
    void oracleUsesFetchFirst() {
        assertEquals(" FETCH FIRST 7 ROWS ONLY", NodeDataService.limitClause("ORACLE", 7));
        assertEquals(" FETCH FIRST 7 ROWS ONLY", NodeDataService.limitClause("oracle", 7));
    }

    @Test
    void otherDialectsKeepLimit() {
        assertEquals(" LIMIT 7", NodeDataService.limitClause("MYSQL", 7));
        assertEquals(" LIMIT 7", NodeDataService.limitClause("DORIS", 7));
        assertEquals(" LIMIT 7", NodeDataService.limitClause("DM8", 7));
        assertEquals(" LIMIT 7", NodeDataService.limitClause(null, 7));
    }
}
