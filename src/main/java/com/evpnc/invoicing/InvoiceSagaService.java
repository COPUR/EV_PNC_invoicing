package com.evpnc.invoicing;
import com.evpnc.invoicing.outbox.OutboxEvent;
import com.evpnc.invoicing.outbox.OutboxRepository;
import com.evpnc.invoicing.persistence.InMemoryInvoicingRepository;
import com.evpnc.invoicing.persistence.InvoicingConfiguration;
import com.evpnc.invoicing.persistence.InvoicingRepository;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;
/** Invoicing saga: joins CDR and payment capture keyed by {@code (tenantId, paymentId)}, dedupes CDR, stages outbox. */
@Service
public class InvoiceSagaService { private static final String DEFAULT_TENANT = "default";
    private static final String DEFAULT_CURRENCY = "TRY";
    private static final Pattern ISO_CURRENCY = Pattern.compile("^[A-Z]{3}$");
    public record IssuedInvoice(String invoiceId, String paymentId, String cdrId, long totalMinor, String currency,
            Instant issuedAt, String driverRef, Long kwhMillis) {
        public IssuedInvoice(String invoiceId, String paymentId, String cdrId, long totalMinor,
                String currency, Instant issuedAt) {
            this(invoiceId, paymentId, cdrId, totalMinor, currency, issuedAt, null, null); } }
    public record InvoiceOutboxEvent(
        String topic, String paymentId, String invoiceId, String state, Instant occurredAt) { }
    /** Statutory AFIR ad-hoc guest charging receipt view with VAT breakdown and zero PII. */
    public record GuestReceipt(String receiptId, String invoiceId, String paymentId, String cdrId,
        long totalMinor, long netMinor, long vatMinor, int vatRateBps, String currency, String state,
        String receiptMode, String legalBasis, boolean accountRequired, boolean vatIncluded,
        Instant issuedAt, Long kwhMillis) { }
    private final GibInvoiceIssuerPort gibInvoiceIssuer; private final InvoicingRepository invoicingRepository;
    private final OutboxRepository outboxRepository; private final ObjectMapper objectMapper;
    private final String invoiceStateChangedTopic; private final int outboxMaxAttempts;
    private final int guestVatRateBps;
    public InvoiceSagaService() { this(new StubGibInvoiceIssuerAdapter()); }
    public InvoiceSagaService(GibInvoiceIssuerPort gibInvoiceIssuer) {
        this(gibInvoiceIssuer, new InvoicingConfiguration.GuestReceiptConfig(
            InvoicingConfiguration.GuestReceiptConfig.DEFAULT_VAT_RATE_BPS)); }
    public InvoiceSagaService(GibInvoiceIssuerPort gibInvoiceIssuer,
            InvoicingConfiguration.GuestReceiptConfig guestConfig) {
        this(gibInvoiceIssuer, new InMemoryInvoicingRepository(Clock.systemUTC()), null, new ObjectMapper(),
            guestConfig, InvoicingRepository.TOPIC_INVOICE_STATE_CHANGED, 0); }
    public InvoiceSagaService(GibInvoiceIssuerPort gibInvoiceIssuer, InvoicingRepository invoicingRepository,
            OutboxRepository outboxRepository, ObjectProvider<ObjectMapper> objectMapperProvider,
            String topic, int outboxMaxAttempts) {
        this(gibInvoiceIssuer, invoicingRepository, outboxRepository,
            objectMapperProvider.getIfAvailable(ObjectMapper::new),
            new InvoicingConfiguration.GuestReceiptConfig(
                InvoicingConfiguration.GuestReceiptConfig.DEFAULT_VAT_RATE_BPS),
            topic, outboxMaxAttempts); }
    @Autowired
    public InvoiceSagaService(GibInvoiceIssuerPort gibInvoiceIssuer, InvoicingRepository invoicingRepository,
            OutboxRepository outboxRepository, ObjectProvider<ObjectMapper> objectMapperProvider,
            ObjectProvider<InvoicingConfiguration.GuestReceiptConfig> guestConfigProvider,
            @Value("${con.kafka.topics.invoice-state-changed:ev.invoice.invoice-state-changed.v1}") String topic,
            @Value("${con.outbox.max-attempts:0}") int outboxMaxAttempts) {
        this(gibInvoiceIssuer, invoicingRepository, outboxRepository,
            objectMapperProvider.getIfAvailable(ObjectMapper::new),
            guestConfigProvider.getIfAvailable(() -> new InvoicingConfiguration.GuestReceiptConfig(
                InvoicingConfiguration.GuestReceiptConfig.DEFAULT_VAT_RATE_BPS)),
            topic, outboxMaxAttempts); }
    private InvoiceSagaService(GibInvoiceIssuerPort g, InvoicingRepository inv, OutboxRepository ob,
            ObjectMapper om, InvoicingConfiguration.GuestReceiptConfig guestCfg, String topic, int maxAtt) {
        this.gibInvoiceIssuer = Objects.requireNonNull(g, "gibInvoiceIssuer must not be null");
        this.invoicingRepository = Objects.requireNonNull(inv, "invoicingRepository");
        this.outboxRepository = ob != null ? ob : (inv instanceof OutboxRepository o ? o : null);
        this.objectMapper = Objects.requireNonNull(om, "objectMapper");
        this.guestVatRateBps = Objects.requireNonNull(guestCfg, "guestConfig").vatRateBps();
        this.invoiceStateChangedTopic = (topic == null || topic.isBlank())
            ? InvoicingRepository.TOPIC_INVOICE_STATE_CHANGED : topic.trim();
        this.outboxMaxAttempts = Math.max(0, maxAtt); }
    public Optional<IssuedInvoice> onCdrReceived(String p, String c) { return onCdrReceived(DEFAULT_TENANT, p, c); }
    public Optional<IssuedInvoice> onCdrReceived(String t, String p, String c) {
        return onCdrReceived(t, p, c, null, null, null, null); }
    public Optional<IssuedInvoice> onCdrReceived(String t, String p, String c,
            String drv, Long kwh, String corr, String tr) {
        if (kwh != null && kwh < 0L) { throw new IllegalArgumentException("kwhMillis must not be negative"); }
        return invoicingRepository.recordCdrAndTryIssue(new InvoicingRepository.CdrEventCommand(
            reqTenant(t), req(p, "paymentId"), req(c, "cdrId"), t2n(drv), kwh, t2n(corr), t2n(tr)),
            gibInvoiceIssuer, outboxRepository, objectMapper, invoiceStateChangedTopic, outboxMaxAttempts); }
    public Optional<IssuedInvoice> onPaymentCaptured(String p, long minor) {
        return onPaymentCaptured(DEFAULT_TENANT, p, minor, DEFAULT_CURRENCY); }
    public Optional<IssuedInvoice> onPaymentCaptured(String t, String p, long minor, String cur) {
        return onPaymentCaptured(t, p, minor, cur, null, null, null, null); }
    public Optional<IssuedInvoice> onPaymentCaptured(String t, String p, long minor,
            String cur, String drv, Instant capAt, String corr, String tr) {
        String vt = reqTenant(t); String vp = req(p, "paymentId");
        if (minor <= 0L) { throw new IllegalArgumentException("totalMinor must be positive"); }
        if (cur == null || !ISO_CURRENCY.matcher(cur).matches()) {
            throw new IllegalArgumentException("currency must be a 3-letter uppercase ISO code"); }
        return invoicingRepository.recordCaptureAndTryIssue(new InvoicingRepository.PaymentCapturedCommand(
            vt, vp, minor, cur, t2n(drv), capAt, t2n(corr), t2n(tr)),
            gibInvoiceIssuer, outboxRepository, objectMapper, invoiceStateChangedTopic, outboxMaxAttempts); }
    public IssuedInvoice getIssuedInvoice(String t, String p) { String vp = req(p, "paymentId");
        return invoicingRepository.findByPaymentId(reqTenant(t), vp)
            .orElseThrow(() -> new InvoiceNotFoundException(vp)); }
    public GuestReceipt getGuestReceipt(String t, String p) {
        IssuedInvoice inv = getIssuedInvoice(t, p);
        long vatMinor = BigDecimal.valueOf(inv.totalMinor())
            .multiply(BigDecimal.valueOf(guestVatRateBps))
            .divide(BigDecimal.valueOf(10_000L + guestVatRateBps), 0, RoundingMode.HALF_UP)
            .longValueExact();
        long netMinor = inv.totalMinor() - vatMinor;
        return new GuestReceipt("RCP-" + inv.invoiceId(), inv.invoiceId(), inv.paymentId(), inv.cdrId(),
            inv.totalMinor(), netMinor, vatMinor, guestVatRateBps, inv.currency(), "ISSUED",
            "GUEST_AFIR", "AFIR_AD_HOC_STATUTORY", false, true, inv.issuedAt(), inv.kwhMillis()); }
    public List<IssuedInvoice> listIssuedInvoices(String t, String drv, String cdr, String pay) {
        return invoicingRepository.findInvoices(reqTenant(t), t2n(drv), t2n(cdr), t2n(pay)); }
    public List<InvoiceOutboxEvent> outboxSnapshot() { return views(outboxRepository.findEvents(
            null, List.of(InvoicingRepository.PRODUCER_INVOICING), null, null, null, null, 500)); }
    public List<InvoiceOutboxEvent> outboxSnapshot(String t) {
        return views(outboxRepository.findEvents(reqTenant(t),
            List.of(InvoicingRepository.PRODUCER_INVOICING), null, null, null, null, 500)); }
    private static List<InvoiceOutboxEvent> views(List<OutboxEvent> evs) {
        return evs.stream().map(e -> new InvoiceOutboxEvent(
            e.topic(), payId(e.partitionKey()), e.aggregateId(), "ISSUED", e.createdAt())).toList(); }
    private static String payId(String pk) {
        int i = pk.indexOf(':'); return i >= 0 && i + 1 < pk.length() ? pk.substring(i + 1) : pk; }
    private static String t2n(String v) { return (v == null || v.isBlank()) ? null : v.trim(); }
    private static String reqTenant(String t) { return req(t, "tenantId").trim().toLowerCase(Locale.ROOT); }
    private static String req(String v, String n) {
        if (v == null || v.isBlank()) { throw new IllegalArgumentException(n + " must not be blank"); } return v; } }
