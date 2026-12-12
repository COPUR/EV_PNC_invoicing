package com.evpnc.invoicing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class InvoicingWalkingSkeletonSmokeTest {

    @LocalServerPort
    private int port;

    @Test
    void bootsApplicationExposesHealthProbesAndRunsHttpSagaEndToEnd() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            for (String path : new String[] {
                "/actuator/health",
                "/actuator/health/liveness",
                "/actuator/health/readiness"
            }) {
                HttpRequest healthRequest = HttpRequest.newBuilder(
                        URI.create("http://localhost:" + port + path))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
                HttpResponse<String> healthResponse = client.send(
                    healthRequest, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, healthResponse.statusCode(), "Expected HTTP 200 from " + path);
                assertTrue(healthResponse.body().contains("\"UP\""), "Expected UP status from " + path);
            }

            String traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

            HttpRequest cdrRequest = HttpRequest.newBuilder(
                    URI.create("http://localhost:" + port + "/v1/invoices/events/cdr"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .header("X-Tenant-Id", "cpo-smoke-1")
                .header("X-Request-ID", "req-smoke-1")
                .header("traceparent", traceparent)
                .POST(HttpRequest.BodyPublishers.ofString(
                    "{\"paymentId\":\"pay-smoke-1\",\"cdrId\":\"CDR-smoke-1\"}"))
                .build();
            HttpResponse<String> cdrResponse = client.send(
                cdrRequest, HttpResponse.BodyHandlers.ofString());
            assertEquals(202, cdrResponse.statusCode());
            assertTrue(cdrResponse.body().contains("\"PENDING_PAYMENT_CAPTURE\""));

            HttpRequest captureRequest = HttpRequest.newBuilder(
                    URI.create("http://localhost:" + port + "/v1/invoices/events/payment-captured"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .header("X-Tenant-Id", "cpo-smoke-1")
                .header("X-Request-ID", "req-smoke-2")
                .header("traceparent", traceparent)
                .POST(HttpRequest.BodyPublishers.ofString(
                    "{\"paymentId\":\"pay-smoke-1\",\"totalMinor\":34900,\"currency\":\"TRY\"}"))
                .build();
            HttpResponse<String> captureResponse = client.send(
                captureRequest, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, captureResponse.statusCode());
            assertTrue(captureResponse.body().contains("\"GIB-pay-smoke-1\""));
            assertTrue(captureResponse.body().contains("\"totalMinor\":34900"));

            HttpRequest lookupRequest = HttpRequest.newBuilder(
                    URI.create("http://localhost:" + port + "/v1/invoices/pay-smoke-1"))
                .timeout(Duration.ofSeconds(5))
                .header("X-Tenant-Id", "cpo-smoke-1")
                .GET()
                .build();
            HttpResponse<String> lookupResponse = client.send(
                lookupRequest, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, lookupResponse.statusCode());
            assertTrue(lookupResponse.body().contains("\"invoiceId\":\"GIB-pay-smoke-1\""));

            HttpRequest crossTenantRequest = HttpRequest.newBuilder(
                    URI.create("http://localhost:" + port + "/v1/invoices/pay-smoke-1"))
                .timeout(Duration.ofSeconds(5))
                .header("X-Tenant-Id", "cpo-other-tenant")
                .GET()
                .build();
            HttpResponse<String> crossTenantResponse = client.send(
                crossTenantRequest, HttpResponse.BodyHandlers.ofString());
            assertEquals(404, crossTenantResponse.statusCode());
            assertTrue(crossTenantResponse.body().contains("\"invoice_not_found\""));

            HttpRequest guestReceiptRequest = HttpRequest.newBuilder(
                    URI.create("http://localhost:" + port + "/v1/guest/receipts/pay-smoke-1"))
                .timeout(Duration.ofSeconds(5))
                .header("X-Tenant-Id", "cpo-smoke-1")
                .GET()
                .build();
            HttpResponse<String> guestReceiptResponse = client.send(
                guestReceiptRequest, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, guestReceiptResponse.statusCode());
            assertTrue(guestReceiptResponse.body().contains("\"receiptMode\":\"GUEST_AFIR\""));
            assertTrue(guestReceiptResponse.body().contains("\"vatMinor\":5817"));
            assertTrue(guestReceiptResponse.body().contains("\"netMinor\":29083"));
        }
    }
}
