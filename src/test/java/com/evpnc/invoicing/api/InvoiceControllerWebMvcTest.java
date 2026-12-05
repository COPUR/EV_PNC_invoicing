package com.evpnc.invoicing.api;

import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.evpnc.invoicing.InvoiceConflictException;
import com.evpnc.invoicing.InvoiceNotFoundException;
import com.evpnc.invoicing.InvoiceSagaService;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(InvoiceController.class)
class InvoiceControllerWebMvcTest {

    private static final String TENANT = "cpo-tr-01";
    private static final String REQUEST_ID = "req-inv-100";
    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private InvoiceSagaService invoiceSagaService;

    @Test
    void getInvoiceByPaymentIdReturnsIssuedInvoiceAndPropagatesCorrelationHeaders() throws Exception {
        var issued = new InvoiceSagaService.IssuedInvoice(
            "GIB-pay-101",
            "pay-101",
            "CDR-101",
            42500L,
            "TRY",
            Instant.parse("2026-12-04T10:15:30Z")
        );
        when(invoiceSagaService.getIssuedInvoice(TENANT, "pay-101")).thenReturn(issued);

        mockMvc.perform(get("/v1/invoices/pay-101")
                .header("X-Tenant-Id", TENANT)
                .header("X-Request-ID", REQUEST_ID)
                .header("traceparent", TRACEPARENT))
            .andExpect(status().isOk())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andExpect(header().string("X-Request-ID", REQUEST_ID))
            .andExpect(header().string("traceparent", TRACEPARENT))
            .andExpect(jsonPath("$.invoiceId").value("GIB-pay-101"))
            .andExpect(jsonPath("$.paymentId").value("pay-101"))
            .andExpect(jsonPath("$.cdrId").value("CDR-101"))
            .andExpect(jsonPath("$.totalMinor").value(42500))
            .andExpect(jsonPath("$.currency").value("TRY"))
            .andExpect(jsonPath("$.state").value("ISSUED"));
    }

    @Test
    void getInvoiceByPaymentIdReturnsRfc9457NotFoundWhenAbsent() throws Exception {
        when(invoiceSagaService.getIssuedInvoice(TENANT, "pay-missing"))
            .thenThrow(new InvoiceNotFoundException("pay-missing"));

        mockMvc.perform(get("/v1/invoices/pay-missing")
                .header("X-Tenant-Id", TENANT)
                .header("X-Request-ID", REQUEST_ID))
            .andExpect(status().isNotFound())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.status").value(404))
            .andExpect(jsonPath("$.code").value("invoice_not_found"))
            .andExpect(jsonPath("$.title").value("Invoice Not Found"))
            .andExpect(jsonPath("$.instance").value("/v1/invoices/pay-missing"))
            .andExpect(jsonPath("$.requestId").value(REQUEST_ID));
    }

    @Test
    void missingTenantHeaderReturnsRfc9457BadRequest() throws Exception {
        mockMvc.perform(get("/v1/invoices/pay-101"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.status").value(400))
            .andExpect(jsonPath("$.code").value("missing_required_header"));
    }

    @Test
    void invalidTraceparentHeaderReturnsRfc9457BadRequest() throws Exception {
        mockMvc.perform(get("/v1/invoices/pay-101")
                .header("X-Tenant-Id", TENANT)
                .header("traceparent", "not-a-valid-traceparent"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.status").value(400))
            .andExpect(jsonPath("$.code").value("invalid_request"));
    }

    @Test
    void ingestCdrReturnsAcceptedWhenAwaitingCaptureAndOkWhenIssued() throws Exception {
        when(invoiceSagaService.onCdrReceived(TENANT, "pay-201", "CDR-201"))
            .thenReturn(Optional.empty());

        mockMvc.perform(post("/v1/invoices/events/cdr")
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"paymentId\":\"pay-201\",\"cdrId\":\"CDR-201\"}"))
            .andExpect(status().isAccepted())
            .andExpect(jsonPath("$.paymentId").value("pay-201"))
            .andExpect(jsonPath("$.status").value("PENDING_PAYMENT_CAPTURE"))
            .andExpect(jsonPath("$.invoice").doesNotExist());

        var issued = new InvoiceSagaService.IssuedInvoice(
            "GIB-pay-202",
            "pay-202",
            "CDR-202",
            19900L,
            "TRY",
            Instant.parse("2026-12-04T10:20:00Z")
        );
        when(invoiceSagaService.onCdrReceived(TENANT, "pay-202", "CDR-202"))
            .thenReturn(Optional.of(issued));

        mockMvc.perform(post("/v1/invoices/events/cdr")
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"paymentId\":\"pay-202\",\"cdrId\":\"CDR-202\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.paymentId").value("pay-202"))
            .andExpect(jsonPath("$.status").value("ISSUED"))
            .andExpect(jsonPath("$.invoice.invoiceId").value("GIB-pay-202"));
    }

    @Test
    void ingestPaymentCapturedValidatesMinorAmountAndIsoCurrency() throws Exception {
        mockMvc.perform(post("/v1/invoices/events/payment-captured")
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"paymentId\":\"pay-301\",\"totalMinor\":0,\"currency\":\"try\"}"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.status").value(400))
            .andExpect(jsonPath("$.code").value("validation_failed"));
    }

    @Test
    void ingestPaymentCapturedReturnsAcceptedAndConflictWhenPayloadConflicts() throws Exception {
        when(invoiceSagaService.onPaymentCaptured(TENANT, "pay-302", 55000L, "TRY"))
            .thenReturn(Optional.empty());

        mockMvc.perform(post("/v1/invoices/events/payment-captured")
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"paymentId\":\"pay-302\",\"totalMinor\":55000,\"currency\":\"TRY\"}"))
            .andExpect(status().isAccepted())
            .andExpect(jsonPath("$.status").value("PENDING_CDR"));

        when(invoiceSagaService.onPaymentCaptured(TENANT, "pay-302", 99000L, "TRY"))
            .thenThrow(new InvoiceConflictException("Conflicting capture amount for paymentId pay-302"));

        mockMvc.perform(post("/v1/invoices/events/payment-captured")
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"paymentId\":\"pay-302\",\"totalMinor\":99000,\"currency\":\"TRY\"}"))
            .andExpect(status().isConflict())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.status").value(409))
            .andExpect(jsonPath("$.code").value("saga_payload_conflict"));
    }

    @Test
    void malformedJsonAndUnsupportedMediaTypeReturnRfc9457Problems() throws Exception {
        mockMvc.perform(post("/v1/invoices/events/cdr")
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{broken-json"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invalid_request"));

        mockMvc.perform(post("/v1/invoices/events/cdr")
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.TEXT_PLAIN)
                .content("hello"))
            .andExpect(status().isUnsupportedMediaType())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("unsupported_media_type"));
    }

    @Test
    void outboxSnapshotReturnsTenantEvents() throws Exception {
        when(invoiceSagaService.outboxSnapshot(TENANT)).thenReturn(List.of(
            new InvoiceSagaService.InvoiceOutboxEvent(
                "ev.invoice.invoice-state-changed.v1",
                "pay-101",
                "GIB-pay-101",
                "ISSUED",
                Instant.parse("2026-12-04T10:15:30Z")
            )
        ));

        mockMvc.perform(get("/v1/invoices/outbox")
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.tenantId").value(TENANT))
            .andExpect(jsonPath("$.events[0].topic").value("ev.invoice.invoice-state-changed.v1"))
            .andExpect(jsonPath("$.events[0].invoiceId").value("GIB-pay-101"));
    }

    @Test
    void methodNotAllowedUnknownResourceAndUnhandledErrorReturnSanitizedRfc9457Problems() throws Exception {
        mockMvc.perform(delete("/v1/invoices/pay-101")
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isMethodNotAllowed())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("method_not_allowed"));

        mockMvc.perform(get("/v1/unknown-endpoint"))
            .andExpect(status().isNotFound())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("resource_not_found"));

        when(invoiceSagaService.getIssuedInvoice(TENANT, "pay-err"))
            .thenThrow(new IllegalStateException("internal database detail should never leak"));

        mockMvc.perform(get("/v1/invoices/pay-err")
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isInternalServerError())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("internal_error"))
            .andExpect(jsonPath("$.detail", not(containsString("database"))));
    }
}
