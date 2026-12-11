package com.evpnc.invoicing.api;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import com.evpnc.invoicing.GibInvoiceIssuerPort;
import com.evpnc.invoicing.InvoiceSagaService;
import com.evpnc.invoicing.outbox.OutboxEvent;
import com.evpnc.invoicing.outbox.OutboxPublisher;
import com.evpnc.invoicing.outbox.OutboxRelayService;
import com.evpnc.invoicing.persistence.InMemoryInvoicingRepository;
import com.evpnc.invoicing.persistence.InvoicingRepository;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.ObjectMapper;
class InvoiceOutboxControllerAndDedupeTest {
    @Test void dedupesDuplicateCdrListsInvoicesAndControlsOutboxRelay() throws Exception {
        Clock clk = Clock.systemUTC(); InMemoryInvoicingRepository repo = new InMemoryInvoicingRepository(clk);
        AtomicInteger gib = new AtomicInteger();
        GibInvoiceIssuerPort issuer = cmd -> { gib.incrementAndGet(); return "GIB-" + cmd.paymentId(); };
        var bf = new StaticListableBeanFactory(); bf.addBean("om", new ObjectMapper());
        InvoiceSagaService svc = new InvoiceSagaService(issuer, repo, repo, bf.getBeanProvider(ObjectMapper.class),
            InvoicingRepository.TOPIC_INVOICE_STATE_CHANGED, 0); OutboxPublisher pub = new OutboxPublisher() {
            @Override public PublishReceipt publish(OutboxEvent e) { return new PublishReceipt(0, 1L); }
            @Override public Optional<PublishReceipt> findPublishedEvent(String t, String p, UUID id) {
                return Optional.empty(); }
            @Override public void resetSession() { }
        }; try (OutboxRelayService relay = new OutboxRelayService(
                repo, pub, clk, List.of("invoicing"), false, 100L, 10, 5, 500L, 5000L, "w1")) {
            MockMvc mvc = MockMvcBuilders.standaloneSetup(new InvoiceController(svc),
                new InvoiceOutboxController(relay)).setControllerAdvice(new GlobalExceptionHandler()).build();
            String cdrJson = "{\"paymentId\":\"pay-1\",\"cdrId\":\"cdr-1\",\"driverRef\":\"drv-1\","
                + "\"kwhMillis\":1200}"; mvc.perform(post("/v1/invoices/events/cdr").header("X-Tenant-Id", "t1")
                .contentType(MediaType.APPLICATION_JSON).content(cdrJson)).andExpect(status().isAccepted());
            mvc.perform(post("/v1/invoices/events/payment-captured").header("X-Tenant-Id", "t1")
                .contentType(MediaType.APPLICATION_JSON).content("{\"paymentId\":\"pay-1\",\"totalMinor\":4200,"
                    + "\"currency\":\"TRY\",\"driverRef\":\"drv-1\"}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.invoice.invoiceId").value("GIB-pay-1"));
            mvc.perform(post("/v1/invoices/events/cdr").header("X-Tenant-Id", "t1")
                .contentType(MediaType.APPLICATION_JSON).content(cdrJson))
                .andExpect(status().isOk()).andExpect(jsonPath("$.invoice.invoiceId").value("GIB-pay-1"));
            assertEquals(1, gib.get()); assertEquals(1, svc.outboxSnapshot("t1").size());
            mvc.perform(post("/v1/invoices/events/cdr").header("X-Tenant-Id", "t1")
                .contentType(MediaType.APPLICATION_JSON).content("{\"paymentId\":\"pay-2\",\"cdrId\":\"cdr-1\"}"))
                .andExpect(status().isConflict());
            mvc.perform(get("/v1/invoices").header("X-Tenant-Id", "t1").param("driverRef", "drv-1")
                .param("cdrId", "cdr-1").param("paymentId", "pay-1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$[0].invoiceId").value("GIB-pay-1"));
            mvc.perform(get("/v1/invoices/outbox/status").header("X-Tenant-Id", "t1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.service").value("invoicing"))
                .andExpect(jsonPath("$.pendingCount").value(1));
            mvc.perform(get("/v1/invoices/outbox/events").header("X-Tenant-Id", "t1").param("limit", "10"))
                .andExpect(status().isOk()).andExpect(jsonPath("$[0].aggregateId").value("GIB-pay-1"));
            mvc.perform(get("/v1/invoices/outbox/events").header("X-Tenant-Id", "t1").param("limit", "0"))
                .andExpect(status().isBadRequest());
            mvc.perform(post("/v1/invoices/outbox/relay/pause").header("X-Tenant-Id", "t1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.relayState").value("PAUSED"));
            mvc.perform(post("/v1/invoices/outbox/relay/resume").header("X-Tenant-Id", "t1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.relayState").value("RUNNING"));
            mvc.perform(post("/v1/invoices/outbox/relay/run-once").header("X-Tenant-Id", "t1")
                .contentType(MediaType.APPLICATION_JSON).content("{\"maxEvents\":5}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.publishedCount").value(1));
            mvc.perform(post("/v1/invoices/outbox/relay/restart").header("X-Tenant-Id", "t1")
                .contentType(MediaType.APPLICATION_JSON).content("{\"flushImmediately\":false}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.generation").value(2));
            String tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
            mvc.perform(post("/v1/invoices/events/cdr").header("X-Tenant-Id", "T2")
                .header("traceparent", tp).contentType(MediaType.APPLICATION_JSON)
                .content("{\"paymentId\":\"pay-mc\",\"cdrId\":\"cdr-mc\"}")).andExpect(status().isAccepted());
            mvc.perform(post("/v1/invoices/events/payment-captured").header("X-Tenant-Id", "t2")
                .header("traceparent", tp).contentType(MediaType.APPLICATION_JSON)
                .content("{\"paymentId\":\"pay-mc\",\"totalMinor\":1500,\"currency\":\"TRY\"}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.invoice.invoiceId").value("GIB-pay-mc"));
            mvc.perform(get("/v1/invoices/pay-mc").header("X-Tenant-Id", "T2"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.invoiceId").value("GIB-pay-mc"));
            assertEquals(tp, repo.findEvents("t2", List.of("invoicing"), null, null, null, null, 10)
                .get(0).traceparent()); } } }
