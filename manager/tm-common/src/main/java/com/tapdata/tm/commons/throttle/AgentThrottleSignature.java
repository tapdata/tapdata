package com.tapdata.tm.commons.throttle;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

/**
 * Ed25519 signature helper binding throttle control-plane capability registration
 * and graceful stop-evidence submissions to the executing Agent process key pair.
 */
public final class AgentThrottleSignature {

    private static final String ALGORITHM = "Ed25519";

    private AgentThrottleSignature() {
    }

    public static KeyPair generateKeyPair() {
        try {
            return KeyPairGenerator.getInstance(ALGORITHM).generateKeyPair();
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Failed to generate Ed25519 key pair for agent throttle identity", ex);
        }
    }

    public static String encodePublicKey(PublicKey publicKey) {
        if (publicKey == null) {
            return null;
        }
        return Base64.getEncoder().encodeToString(publicKey.getEncoded());
    }

    public static String encodePrivateKey(PrivateKey privateKey) {
        if (privateKey == null) {
            return null;
        }
        return Base64.getEncoder().encodeToString(privateKey.getEncoded());
    }

    public static KeyPair restoreKeyPair(String publicKeyBase64, String privateKeyBase64) {
        PublicKey publicKey = decodePublicKey(publicKeyBase64);
        PrivateKey privateKey = decodePrivateKey(privateKeyBase64);
        if (publicKey == null || privateKey == null) {
            return null;
        }
        String probe = "SELF_CHECK";
        String sig = sign(privateKey, probe);
        if (!verify(encodePublicKey(publicKey), probe, sig)) {
            return null;
        }
        return new KeyPair(publicKey, privateKey);
    }

    public static boolean isValidPublicKey(String publicKeyBase64) {
        return decodePublicKey(publicKeyBase64) != null;
    }

    public static String capabilityPayload(String agentId, long reportedAt, String publicKeyBase64) {
        return capabilityPayload(agentId, reportedAt, publicKeyBase64, null);
    }

    public static String capabilityPayload(
            String agentId,
            long reportedAt,
            String publicKeyBase64,
            String processSessionId) {
        String base = "CAP|" + normalize(agentId) + "|" + reportedAt + "|" + normalize(publicKeyBase64);
        if (processSessionId == null || processSessionId.isBlank()) {
            return base;
        }
        return base + "|" + normalize(processSessionId);
    }

    public static String resumeAuthorizePayload(
            String agentId,
            String taskId,
            long expectedRunEpoch,
            String singletonLock,
            String processSessionId,
            long requestedAt) {
        return "RESUME|"
                + normalize(agentId) + "|"
                + normalize(taskId) + "|"
                + expectedRunEpoch + "|"
                + normalize(singletonLock) + "|"
                + normalize(processSessionId) + "|"
                + requestedAt;
    }

    public static String keyRotationPayload(String agentId, String previousPublicKeyBase64, String newPublicKeyBase64) {
        return "ROTATE|" + normalize(agentId) + "|" + normalize(previousPublicKeyBase64) + "|" + normalize(newPublicKeyBase64);
    }

    public static String stopEvidencePayload(TaskThrottleStopEvidenceDto dto) {
        if (dto == null) {
            return "";
        }
        return "STOP|"
                + normalize(dto.getTaskId()) + "|"
                + normalize(dto.getOldAgentId()) + "|"
                + dto.getOldRunEpoch() + "|"
                + normalize(dto.getEvidenceRef()) + "|"
                + dto.getObservedAt() + "|"
                + dto.isWriteSettled() + "|"
                + dto.isProcessExited();
    }

    public static String sign(PrivateKey privateKey, String payload) {
        if (privateKey == null || payload == null) {
            return null;
        }
        try {
            Signature sig = Signature.getInstance(ALGORITHM);
            sig.initSign(privateKey);
            sig.update(payload.getBytes(StandardCharsets.UTF_8));
            return Base64.getEncoder().encodeToString(sig.sign());
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Failed to sign agent throttle payload", ex);
        }
    }

    public static boolean verify(String publicKeyBase64, String payload, String signatureBase64) {
        if (publicKeyBase64 == null || publicKeyBase64.isBlank()
                || payload == null || payload.isEmpty()
                || signatureBase64 == null || signatureBase64.isBlank()) {
            return false;
        }
        PublicKey publicKey = decodePublicKey(publicKeyBase64);
        if (publicKey == null) {
            return false;
        }
        try {
            byte[] signatureBytes = Base64.getDecoder().decode(signatureBase64.trim());
            Signature sig = Signature.getInstance(ALGORITHM);
            sig.initVerify(publicKey);
            sig.update(payload.getBytes(StandardCharsets.UTF_8));
            return sig.verify(signatureBytes);
        } catch (GeneralSecurityException | IllegalArgumentException ex) {
            return false;
        }
    }

    private static PublicKey decodePublicKey(String publicKeyBase64) {
        if (publicKeyBase64 == null || publicKeyBase64.isBlank()) {
            return null;
        }
        try {
            byte[] decoded = Base64.getDecoder().decode(publicKeyBase64.trim());
            return KeyFactory.getInstance(ALGORITHM).generatePublic(new X509EncodedKeySpec(decoded));
        } catch (GeneralSecurityException | IllegalArgumentException ex) {
            return null;
        }
    }

    private static PrivateKey decodePrivateKey(String privateKeyBase64) {
        if (privateKeyBase64 == null || privateKeyBase64.isBlank()) {
            return null;
        }
        try {
            byte[] decoded = Base64.getDecoder().decode(privateKeyBase64.trim());
            return KeyFactory.getInstance(ALGORITHM).generatePrivate(new PKCS8EncodedKeySpec(decoded));
        } catch (GeneralSecurityException | IllegalArgumentException ex) {
            return null;
        }
    }

    private static String normalize(String value) {
        return value == null ? "" : value.trim();
    }
}
