package com.datamodel.service.llm;

import com.datamodel.common.BizException;
import com.datamodel.common.crypto.AesGcmCipher;
import com.datamodel.config.AppProperties;
import com.datamodel.domain.FlowEntity;
import com.datamodel.domain.LlmCredentialEntity;
import com.datamodel.dto.LlmKeyStatus;
import com.datamodel.mapper.FlowMapper;
import com.datamodel.mapper.LlmCredentialMapper;
import com.datamodel.service.doris.DorisClient;
import com.datamodel.service.doris.DorisNameSanitizer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LlmCredentialServiceTest {

    private static final long FLOW_ID = 7L;
    private static final String NODE_ID = "n1";
    private static final String PLAIN_KEY = "sk-qa-2026-local-mock";

    private final LlmCredentialMapper mapper = mock(LlmCredentialMapper.class);
    private final FlowMapper flowMapper = mock(FlowMapper.class);
    private AesGcmCipher cipher;
    private LlmCredentialService service;
    private LlmCredentialEntity stored;

    @BeforeEach
    void setUp() {
        AppProperties props = new AppProperties();
        props.getSecurity().setAesKey("0123456789abcdef0123456789abcdef");
        cipher = new AesGcmCipher(props);

        when(flowMapper.selectById(FLOW_ID)).thenReturn(new FlowEntity());
        when(mapper.selectOne(any())).thenAnswer(invocation -> stored);
        when(mapper.insert(any(LlmCredentialEntity.class))).thenAnswer(invocation -> {
            stored = invocation.getArgument(0);
            return 1;
        });
        when(mapper.updateById(any(LlmCredentialEntity.class))).thenAnswer(invocation -> {
            stored = invocation.getArgument(0);
            return 1;
        });
        when(mapper.deleteById(nullable(java.io.Serializable.class))).thenAnswer(invocation -> {
            stored = null;
            return 1;
        });

        service = new LlmCredentialService(mapper, flowMapper, cipher,
                mock(DorisClient.class), new DorisNameSanitizer());
    }

    @Test
    void maskOnlyRevealsHeadAndTail() {
        assertEquals("****", LlmCredentialService.mask("short"));
        assertEquals("****", LlmCredentialService.mask("12345678"));
        assertEquals("sk-q****mock", LlmCredentialService.mask(PLAIN_KEY));
        assertEquals("****", LlmCredentialService.mask(null));
    }

    @Test
    void putStoresCiphertextAndReturnsMask() {
        LlmKeyStatus status = service.put(FLOW_ID, NODE_ID, PLAIN_KEY);

        assertTrue(status.isHasKey());
        assertEquals("sk-q****mock", status.getMask());
        assertNotEquals(PLAIN_KEY, stored.getApiKeyEnc());
        assertFalse(stored.getApiKeyEnc().contains(PLAIN_KEY));
        assertTrue(stored.getApiKeyEnc().startsWith("v1:"));
        assertEquals("sk-q****mock", stored.getKeyMask());
        assertEquals(PLAIN_KEY, cipher.decrypt(stored.getApiKeyEnc()));
    }

    @Test
    void putTwiceUpdatesSameRowWithoutPlaintextLeak() {
        service.put(FLOW_ID, NODE_ID, PLAIN_KEY);
        service.put(FLOW_ID, NODE_ID, "sk-qa-second-key-9999");

        verify(mapper, times(1)).insert(any(LlmCredentialEntity.class));
        verify(mapper, times(1)).updateById(any(LlmCredentialEntity.class));
        assertEquals("sk-q****9999", stored.getKeyMask());
        assertFalse(stored.getApiKeyEnc().contains("second"));
    }

    @Test
    void statusAndPlainKeyReflectSavedKey() {
        assertFalse(service.status(FLOW_ID, NODE_ID).isHasKey());
        assertNull(service.plainKey(FLOW_ID, NODE_ID));

        service.put(FLOW_ID, NODE_ID, PLAIN_KEY);
        LlmKeyStatus status = service.status(FLOW_ID, NODE_ID);
        assertTrue(status.isHasKey());
        assertEquals("sk-q****mock", status.getMask());
        assertEquals(PLAIN_KEY, service.plainKey(FLOW_ID, NODE_ID));
        assertEquals("sk-q****mock", service.maskOf(FLOW_ID, NODE_ID));
    }

    @Test
    void deleteIsIdempotent() {
        service.put(FLOW_ID, NODE_ID, PLAIN_KEY);
        assertFalse(service.delete(FLOW_ID, NODE_ID).isHasKey());
        assertFalse(service.delete(FLOW_ID, NODE_ID).isHasKey());
        assertNull(service.plainKey(FLOW_ID, NODE_ID));
        verify(mapper, times(1)).deleteById(nullable(java.io.Serializable.class));
    }

    @Test
    void emptyOrOversizedKeyIsRejected() {
        BizException empty = assertThrows(BizException.class,
                () -> service.put(FLOW_ID, NODE_ID, "   "));
        assertEquals("LLM_KEY_EMPTY", ((Map<?, ?>) empty.getData()).get("reason"));

        BizException tooLong = assertThrows(BizException.class,
                () -> service.put(FLOW_ID, NODE_ID, "k".repeat(4097)));
        assertEquals("LLM_KEY_EMPTY", ((Map<?, ?>) tooLong.getData()).get("reason"));
        verify(mapper, never()).insert(any(LlmCredentialEntity.class));
    }

    @Test
    void undecryptableKeyAsksToResetWithoutLeakingCiphertext() {
        LlmCredentialEntity broken = new LlmCredentialEntity();
        broken.setFlowId(FLOW_ID);
        broken.setNodeId(NODE_ID);
        broken.setApiKeyEnc("not-a-cipher");
        broken.setKeyMask("****");
        stored = broken;

        BizException e = assertThrows(BizException.class,
                () -> service.plainKey(FLOW_ID, NODE_ID));
        assertEquals("LLM_KEY_DECRYPT_FAILED", ((Map<?, ?>) e.getData()).get("reason"));
        assertFalse(e.getMessage().contains("not-a-cipher"));
    }

    @Test
    void unknownFlowIsNotFound() {
        when(flowMapper.selectById(FLOW_ID)).thenReturn(null);
        BizException e = assertThrows(BizException.class,
                () -> service.status(FLOW_ID, NODE_ID));
        assertEquals("任务不存在", e.getMessage());
    }
}
