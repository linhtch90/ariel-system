package io.ariel.query.web;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "management.otlp.metrics.export.enabled=false")
@AutoConfigureMockMvc
class AnalyticsQueryControllerIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void servesTenantSummaryOverHttpFromReadThroughNearCache() throws Exception {
        String tenantId = "tenant-dashboard-" + java.util.UUID.randomUUID();

        mockMvc.perform(get("/api/v1/analytics/tenants/" + tenantId + "/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value(tenantId))
                .andExpect(jsonPath("$.totalTransactions").value(1250));

        mockMvc.perform(get("/api/v1/analytics/tenants/" + tenantId + "/telemetry")
                        .param("bucketDay", "2026-12-06")
                        .param("limit", "50"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$").isArray());
    }
}
