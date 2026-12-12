package com.evpnc.invoicing.api;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.evpnc.invoicing.InvoiceNotFoundException;
import com.evpnc.invoicing.InvoiceSagaService;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(GuestReceiptController.class)
class GuestReceiptControllerWebMvcTest {

    private static final String TENANT = "cpo-tr-01";
    private static final String REQUEST_ID = "req-guest-100";
    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private InvoiceSagaService invoiceSagaService;

    @Test
    void getGuestReceiptReturnsVatBreakdownAndZeroPiiWithCorrelationHeaders() throws Exception {
        var receipt = new InvoiceSagaService.GuestReceipt(
            "RCP-GIB-pay-guest-101",
            "GIB-pay-guest-101",
            "pay-guest-101",
            "CDR-guest-101",
            12000L,
            10000L,
            2000L,
            2000,
            "TRY",
            "ISSUED",
            "GUEST_AFIR",
            "AFIR_AD_HOC_STATUTORY",
            false,
            true,
            Instant.parse("2026-12-12T10:15:30Z"),
            15250L
        );
        when(invoiceSagaService.getGuestReceipt(TENANT, "pay-guest-101")).thenReturn(receipt);

        mockMvc.perform(get("/v1/guest/receipts/pay-guest-101")
                .header("X-Tenant-Id", TENANT)
                .header("X-Request-ID", REQUEST_ID)
                .header("traceparent", TRACEPARENT))
            .andExpect(status().isOk())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andExpect(header().string("X-Request-ID", REQUEST_ID))
            .andExpect(header().string("traceparent", TRACEPARENT))
            .andExpect(jsonPath("$.receiptId").value("RCP-GIB-pay-guest-101"))
            .andExpect(jsonPath("$.invoiceId").value("GIB-pay-guest-101"))
            .andExpect(jsonPath("$.paymentId").value("pay-guest-101"))
            .andExpect(jsonPath("$.totalMinor").value(12000))
            .andExpect(jsonPath("$.netMinor").value(10000))
            .andExpect(jsonPath("$.vatMinor").value(2000))
            .andExpect(jsonPath("$.vatRateBps").value(2000))
            .andExpect(jsonPath("$.receiptMode").value("GUEST_AFIR"))
            .andExpect(jsonPath("$.legalBasis").value("AFIR_AD_HOC_STATUTORY"))
            .andExpect(jsonPath("$.accountRequired").value(false))
            .andExpect(jsonPath("$.vatIncluded").value(true))
            .andExpect(content().string(not(containsString("driverRef"))))
            .andExpect(content().string(not(containsString("licensePlate"))));
    }

    @Test
    void returnsProblemDetailsForMissingReceiptOrInvalidPaymentIdOrMissingTenant() throws Exception {
        when(invoiceSagaService.getGuestReceipt(TENANT, "pay-missing"))
            .thenThrow(new InvoiceNotFoundException("pay-missing"));

        mockMvc.perform(get("/v1/guest/receipts/pay-missing")
                .header("X-Tenant-Id", TENANT)
                .header("X-Request-ID", REQUEST_ID))
            .andExpect(status().isNotFound())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invoice_not_found"));

        mockMvc.perform(get("/v1/guest/receipts/bad$id")
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invalid_request"));

        mockMvc.perform(get("/v1/guest/receipts/pay-guest-101"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("missing_required_header"));
    }
}
