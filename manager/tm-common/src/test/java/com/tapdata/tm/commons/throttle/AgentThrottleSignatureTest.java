package com.tapdata.tm.commons.throttle;

import org.junit.jupiter.api.Test;

import java.security.KeyPair;

import static org.junit.jupiter.api.Assertions.*;

class AgentThrottleSignatureTest {

    @Test
    void generatesKeyPairSignsAndVerifiesCapabilityRotationAndStopPayloads() {
        KeyPair kp1 = AgentThrottleSignature.generateKeyPair();
        KeyPair kp2 = AgentThrottleSignature.generateKeyPair();
        String pub1 = AgentThrottleSignature.encodePublicKey(kp1.getPublic());
        String pub2 = AgentThrottleSignature.encodePublicKey(kp2.getPublic());

        assertNotNull(pub1);
        assertTrue(AgentThrottleSignature.isValidPublicKey(pub1));
        assertNull(AgentThrottleSignature.encodePublicKey(null));
        assertFalse(AgentThrottleSignature.isValidPublicKey(null));
        assertFalse(AgentThrottleSignature.isValidPublicKey("   "));
        assertFalse(AgentThrottleSignature.isValidPublicKey("not-valid-base64!!!"));
        assertFalse(AgentThrottleSignature.isValidPublicKey("AAAA"));

        String capPayload = AgentThrottleSignature.capabilityPayload(" agent-1 ", 12345L, pub1);
        assertEquals("CAP|agent-1|12345|" + pub1, capPayload);
        String capSig = AgentThrottleSignature.sign(kp1.getPrivate(), capPayload);
        assertTrue(AgentThrottleSignature.verify(pub1, capPayload, capSig));
        assertFalse(AgentThrottleSignature.verify(pub2, capPayload, capSig));

        String rotPayload = AgentThrottleSignature.keyRotationPayload("agent-1", pub1, pub2);
        assertEquals("ROTATE|agent-1|" + pub1 + "|" + pub2, rotPayload);
        String rotSig = AgentThrottleSignature.sign(kp1.getPrivate(), rotPayload);
        assertTrue(AgentThrottleSignature.verify(pub1, rotPayload, rotSig));
        assertFalse(AgentThrottleSignature.verify(pub1, rotPayload + "x", rotSig));

        assertEquals("", AgentThrottleSignature.stopEvidencePayload(null));
        TaskThrottleStopEvidenceDto dto = TaskThrottleStopEvidenceDto.builder()
                .taskId("task-1")
                .oldAgentId("agent-1")
                .oldRunEpoch(7L)
                .evidenceRef("ref-1")
                .observedAt(999L)
                .writeSettled(true)
                .processExited(false)
                .build();
        String stopPayload = AgentThrottleSignature.stopEvidencePayload(dto);
        assertEquals("STOP|task-1|agent-1|7|ref-1|999|true|false", stopPayload);
        String stopSig = AgentThrottleSignature.sign(kp1.getPrivate(), stopPayload);
        assertTrue(AgentThrottleSignature.verify(pub1, stopPayload, stopSig));

        // Tampering any field invalidates signature
        dto.setProcessExited(true);
        assertFalse(AgentThrottleSignature.verify(pub1, AgentThrottleSignature.stopEvidencePayload(dto), stopSig));

        // Null / blank / malformed inputs fail safely without throwing
        assertNull(AgentThrottleSignature.sign(null, stopPayload));
        assertNull(AgentThrottleSignature.sign(kp1.getPrivate(), null));
        assertFalse(AgentThrottleSignature.verify(null, stopPayload, stopSig));
        assertFalse(AgentThrottleSignature.verify(" ", stopPayload, stopSig));
        assertFalse(AgentThrottleSignature.verify(pub1, null, stopSig));
        assertFalse(AgentThrottleSignature.verify(pub1, "", stopSig));
        assertFalse(AgentThrottleSignature.verify(pub1, stopPayload, null));
        assertFalse(AgentThrottleSignature.verify(pub1, stopPayload, " "));
        assertFalse(AgentThrottleSignature.verify("bad-key", stopPayload, stopSig));
        assertFalse(AgentThrottleSignature.verify(pub1, stopPayload, "not-base64!!!"));
        assertFalse(AgentThrottleSignature.verify(pub1, stopPayload, "AAAA"));
    }
}
