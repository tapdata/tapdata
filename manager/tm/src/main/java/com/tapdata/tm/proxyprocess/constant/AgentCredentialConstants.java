package com.tapdata.tm.proxyprocess.constant;

/** Constants for requests made by a proxied agent. */
public final class AgentCredentialConstants {

    /** Header carrying an agent's own access token on calls to TM. */
    public static final String AGENT_TOKEN_HEADER = "Authorization";

    private AgentCredentialConstants() {
    }
}
