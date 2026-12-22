package com.tencentcloudapi.observability.agentscope;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** AGENTOBS_* environment variables take precedence over the legacy CLS_* aliases. */
class ClsConfigEnvAliasTest {

    private List<String> warnings;

    @BeforeEach
    void resetWarnings() {
        warnings = new ArrayList<>();
        ClsConfig.resetEnvConflictWarningsForTest();
        ClsConfig.envConflictWarningSinkForTest = warnings::add;
    }

    @AfterEach
    void restoreSink() {
        ClsConfig.envConflictWarningSinkForTest = null;
        ClsConfig.resetEnvConflictWarningsForTest();
    }

    private static Map<String, String> env(String... pairs) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put(pairs[i], pairs[i + 1]);
        }
        return map;
    }

    @Test
    void agentObsWinsOverLegacyInProcessEnv() {
        String value = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(ClsConfig.ENV_AGENTOBS_ENDPOINT, "agentobs", ClsConfig.ENV_ENDPOINT, "legacy"),
                env(), "");
        assertEquals("agentobs", value);
    }

    @Test
    void legacyStillWorksWhenAgentObsIsUnset() {
        String value = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(ClsConfig.ENV_ENDPOINT, "legacy"), env(), "");
        assertEquals("legacy", value);
    }

    @Test
    void blankAgentObsFallsBackToLegacy() {
        String value = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(ClsConfig.ENV_AGENTOBS_ENDPOINT, "   ", ClsConfig.ENV_ENDPOINT, "legacy"),
                env(), "");
        assertEquals("legacy", value);
    }

    @Test
    void explicitValueWinsOverBothEnvNames() {
        String value = ClsConfig.resolve("explicit",
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(ClsConfig.ENV_AGENTOBS_ENDPOINT, "agentobs", ClsConfig.ENV_ENDPOINT, "legacy"),
                env(), "");
        assertEquals("explicit", value);
    }

    @Test
    void processEnvLegacyWinsOverDotEnvAgentObs() {
        // Process environment always wins over the .env file, whichever spelling it uses.
        String value = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(ClsConfig.ENV_ENDPOINT, "legacy-env"),
                env(ClsConfig.ENV_AGENTOBS_ENDPOINT, "agentobs-file"), "");
        assertEquals("legacy-env", value);
    }

    @Test
    void dotEnvPrefersAgentObsOverLegacy() {
        String value = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(),
                env(ClsConfig.ENV_AGENTOBS_ENDPOINT, "agentobs-file", ClsConfig.ENV_ENDPOINT, "legacy-file"),
                "");
        assertEquals("agentobs-file", value);
    }

    @Test
    void dotEnvLegacyStillWorks() {
        String value = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(), env(ClsConfig.ENV_ENDPOINT, "legacy-file"), "");
        assertEquals("legacy-file", value);
    }

    @Test
    void defaultUsedWhenNothingIsSet() {
        String value = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(), env(), "fallback");
        assertEquals("fallback", value);
    }

    @Test
    void constantNamesExposeBothSpellings() {
        assertEquals("AGENTOBS_ENDPOINT", ClsConfig.ENV_AGENTOBS_ENDPOINT);
        assertEquals("CLS_ENDPOINT", ClsConfig.ENV_ENDPOINT);
        assertEquals("AGENTOBS_API_KEY", ClsConfig.ENV_AGENTOBS_API_KEY);
        assertEquals("CLS_API_KEY", ClsConfig.ENV_API_KEY);
        assertEquals("AGENTOBS_TRACE_DEBUG", ClsConfig.ENV_AGENTOBS_TRACE_DEBUG);
        assertEquals("CLS_TRACE_DEBUG", ClsConfig.ENV_TRACE_DEBUG);
    }

    @Test
    void conflictWarningLoggedOnceWithVariableNamesOnly() {
        for (int i = 0; i < 2; i++) {
            String value = ClsConfig.resolve(null,
                    ClsConfig.ENV_AGENTOBS_API_KEY, ClsConfig.ENV_API_KEY,
                    env(ClsConfig.ENV_AGENTOBS_API_KEY, "secret-primary-val",
                            ClsConfig.ENV_API_KEY, "secret-legacy-val"),
                    env(), "");
            assertEquals("secret-primary-val", value);
        }
        assertEquals(1, warnings.size());
        String msg = warnings.get(0);
        assertTrue(msg.contains(ClsConfig.ENV_AGENTOBS_API_KEY));
        assertTrue(msg.contains(ClsConfig.ENV_API_KEY));
        assertFalse(msg.contains("secret-primary-val"));
        assertFalse(msg.contains("secret-legacy-val"));
    }

    @Test
    void sameValuesDoNotWarn() {
        String value = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(ClsConfig.ENV_AGENTOBS_ENDPOINT, " ap-guangzhou.cls.tencentcs.com ",
                        ClsConfig.ENV_ENDPOINT, "ap-guangzhou.cls.tencentcs.com"),
                env(), "");
        assertEquals(" ap-guangzhou.cls.tencentcs.com ", value);
        assertTrue(warnings.isEmpty());
    }

    @Test
    void blankLegacyDoesNotWarnOrMaskDotEnv() {
        String withPrimary = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(ClsConfig.ENV_AGENTOBS_ENDPOINT, "agentobs-val",
                        ClsConfig.ENV_ENDPOINT, "   "),
                env(), "");
        assertEquals("agentobs-val", withPrimary);
        assertTrue(warnings.isEmpty());

        String fromDotEnv = ClsConfig.resolve(null,
                ClsConfig.ENV_AGENTOBS_ENDPOINT, ClsConfig.ENV_ENDPOINT,
                env(ClsConfig.ENV_ENDPOINT, "   "),
                env(ClsConfig.ENV_AGENTOBS_ENDPOINT, "dotenv-val"), "");
        assertEquals("dotenv-val", fromDotEnv);
        assertTrue(warnings.isEmpty());
    }
}
