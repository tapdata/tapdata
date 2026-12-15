package com.tapdata.tm.proxyprocess.service.auth;

import com.tapdata.tm.proxyprocess.entity.AgentProcessEntity;
import lombok.extern.slf4j.Slf4j;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * The standard credential chain for a proxied agent (an "AgentProcess").
 *
 * <p>Every proxied service TM manages - the Db2 for z CDC Reader today, any
 * later proxy service - needs the same four things, and this is where they
 * live together so a new agent type reuses them instead of re-deriving a
 * scheme:
 *
 * <ol>
 *   <li><b>Inbound from the agent.</b> The agent authenticates with the access
 *       code it was deployed with and presents the resulting bearer token on
 *       every call to TM. {@link #authenticateAgent} resolves it.</li>
 *   <li><b>The agent's own client.</b> The agent generates a client id/secret,
 *       reports them, and TM records an encrypted copy for its authorized
 *       reveal API. The Reader validates the credentials and issues its own
 *       access token; TM does not register this client with its authorization
 *       server. {@link #acceptAgentCredentials} records them; legacy TM OAuth
 *       client rows from the former issuer flow are removed.</li>
 *   <li><b>Inbound from a caller.</b> Callers (TM's own command forwarding, and
 *       any connector) obtain an access token from the token URL.
 *       {@link #tokenForAgent} supplies the one TM itself presents.</li>
 *   <li><b>At-rest handling.</b> The secret is stored hashed for change
 *       detection and encrypted for the deliberate reveal an operator uses when
 *       configuring a caller. {@link #revealSecret} reads it back.</li>
 * </ol>
 *
 * <p>The credential belongs to the agent, not to TM. TM stores it only as
 * Reader metadata and does not use it to issue OAuth tokens.
 */
@Service
@Slf4j
public class AgentCredentialService {

    private final AgentTokenValidator tokenValidator;
    private final AgentLegacyOAuthClientCleanup legacyClientCleanup;
    private final AgentSecretCipher secretCipher;
    private final AgentAccessTokenIssuer tokenIssuer;

    @Autowired
    public AgentCredentialService(AgentTokenValidator tokenValidator,
                                  AgentLegacyOAuthClientCleanup legacyClientCleanup,
                                  AgentSecretCipher secretCipher,
                                  AgentAccessTokenIssuer tokenIssuer) {
        this.tokenValidator = tokenValidator;
        this.legacyClientCleanup = legacyClientCleanup;
        this.secretCipher = secretCipher;
        this.tokenIssuer = tokenIssuer;
    }

    /**
     * Resolve the owning user behind an agent's inbound bearer token.
     *
     * @return the user, or {@code null} when the token is missing or invalid
     */
    public ObjectId authenticateAgent(String authorization) {
        return tokenValidator.authenticate(authorization);
    }

    /**
     * Record the client credentials an agent reported about itself.
     *
     * <p>Validates the three values as a group, keeps a hash for change detection
     * and an encrypted copy for the reveal endpoint. The Reader is the token
     * issuer, so these credentials are deliberately not published as a TM
     * OAuth2 client.
     *
     * @param agent       the registration being updated
     * @param clientId    24-hex client id the agent generated
     * @param secret      plaintext secret the agent generated
     * @return true when the stored secret changed
     * @throws IllegalArgumentException when the credentials are incomplete or malformed
     */
    public boolean acceptAgentCredentials(AgentProcessEntity agent, String clientId,
                                          String secret) {
        if (!AgentCredentialPolicy.isValidSecret(secret)) {
            throw new IllegalArgumentException("Agent client secret is invalid");
        }
        if (!AgentCredentialPolicy.isObjectIdHex(clientId)) {
            throw new IllegalArgumentException(
                    "Agent client id must be a 24 character hex string");
        }
        boolean changed = agent.getClientSecretHash() == null
                || !secretCipher.matches(secret, agent.getClientSecretHash());
        String previousClientId = agent.getClientId();
        agent.setClientId(clientId);
        if (changed) {
            agent.setClientSecretHash(secretCipher.hash(secret));
            agent.setClientSecretCipher(secretCipher.encrypt(secret));
        }
        /* Remove any TM-issued Reader clients left by the previous flow. */
        removeLegacyClient(previousClientId);
        removeLegacyClient(clientId);
        return changed;
    }

    /** Remove a legacy TM-issued client when its Reader registration is deleted. */
    public void revokeAgent(String clientId) {
        removeLegacyOAuthClient(clientId);
    }

    /** Remove a legacy TM-issued client without changing the stored Reader metadata. */
    public void removeLegacyOAuthClient(String clientId) {
        removeLegacyClient(clientId);
    }

    private void removeLegacyClient(String clientId) {
        if (clientId == null || clientId.isEmpty()) {
            return;
        }
        try {
            legacyClientCleanup.remove(clientId);
        } catch (RuntimeException e) {
            log.warn("Unable to remove legacy TM OAuth client {}: {}", clientId,
                    e.getMessage());
        }
    }

    /** Token TM presents when calling into the agent. */
    public String tokenForAgent(AgentProcessEntity agent) {
        return tokenIssuer.tokenFor(agent);
    }

    /** Drop a cached token after the agent rejected it. */
    public void invalidateAgentToken(AgentProcessEntity agent) {
        tokenIssuer.invalidate(agent);
    }

    /**
     * Read back the secret an agent reported.
     *
     * @throws IllegalStateException when the stored value cannot be decrypted,
     *     so the operator is told to read it off the agent rather than being
     *     handed a wrong value
     */
    public String revealSecret(AgentProcessEntity agent) {
        String secret = secretCipher.decrypt(agent.getClientSecretCipher());
        if (secret == null) {
            throw new IllegalStateException(
                    "Stored client secret cannot be decrypted; read it from the agent configuration");
        }
        return secret;
    }

}
