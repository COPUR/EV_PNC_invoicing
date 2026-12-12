package com.evpnc.invoicing.persistence;
import com.evpnc.invoicing.outbox.KafkaOutboxPublisher;
import com.evpnc.invoicing.outbox.OutboxPublisher;
import com.evpnc.invoicing.outbox.OutboxRelayService;
import com.evpnc.invoicing.outbox.OutboxRepository;
import com.evpnc.invoicing.outbox.OutboxSchemaMigrationRunner;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Clock;
import java.util.Arrays;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.ObjectMapper;
/** Twelve-Factor Spring configuration wiring shared {@link DataSource}, repository, publisher, and relay. */
@Configuration
public class InvoicingConfiguration {
    @Bean Clock clock() { return Clock.systemUTC(); }
    /** Single-loader policy configuration for AFIR statutory guest receipts. */
    public record GuestReceiptConfig(int vatRateBps) {
        public static final int DEFAULT_VAT_RATE_BPS = 2000;
        public GuestReceiptConfig {
            if (vatRateBps < 0 || vatRateBps > 10_000) {
                throw new IllegalArgumentException("guestVatRateBps must be between 0 and 10000");
            }
        }
    }
    @Bean public GuestReceiptConfig guestReceiptConfig(
            @Value("${con.invoicing.guest-vat-rate-bps:2000}") int vatRateBps) {
        return new GuestReceiptConfig(vatRateBps);
    }
    @Bean(destroyMethod = "close") @ConditionalOnExpression("!'${con.storage.database-url:}'.trim().isEmpty()")
    HikariDataSource primaryDataSource(@Value("${con.storage.database-url:}") String u,
            @Value("${con.storage.database-user:}") String usr, @Value("${con.storage.database-password:}") String pw) {
        HikariConfig c = new HikariConfig(); c.setJdbcUrl(u == null ? "" : u.trim());
        c.setUsername(usr == null ? "" : usr.trim()); c.setPassword(pw == null ? "" : pw);
        c.setMaximumPoolSize(6); c.setMinimumIdle(1); c.setConnectionTimeout(5000L);
        c.setPoolName("con-invoicing-primary-hikari"); return new HikariDataSource(c); }
    @Bean @ConditionalOnBean(DataSource.class)
    PlatformTransactionManager transactionManager(DataSource ds) { return new DataSourceTransactionManager(ds); }
    @Bean StoreHolder storeHolder(Clock clk, ObjectProvider<DataSource> dsP,
            ObjectProvider<PlatformTransactionManager> txP,
            @Value("${con.storage.database-required:false}") boolean req) {
        DataSource ds = dsP.getIfAvailable(); PlatformTransactionManager tx = txP.getIfAvailable();
        if (ds == null || tx == null) {
            if (req) { throw new IllegalStateException("DATABASE_URL required when DATABASE_REQUIRED=true"); }
            return new StoreHolder(new InMemoryInvoicingRepository(clk)); }
        OutboxSchemaMigrationRunner.migrate(ds); return new StoreHolder(new PostgresInvoicingRepository(ds, tx, clk)); }
    @Bean InvoicingRepository invoicingRepository(StoreHolder h) { return h.inv; }
    @Bean @Primary OutboxRepository outboxRepository(StoreHolder h) { return h.ob; }
    @Bean OutboxPublisher outboxPublisher(ObjectProvider<ObjectMapper> omP,
            @Value("${con.kafka.bootstrap-servers:}") String bs,
            @Value("${con.kafka.client-id:con-invoicing-outbox}") String cid,
            @Value("${con.kafka.max-block-ms:800}") int mb, @Value("${con.kafka.request-timeout-ms:700}") int rt,
            @Value("${con.kafka.delivery-timeout-ms:1000}") int dt,
            @Value("${con.kafka.socket-setup-timeout-ms:700}") int st,
            @Value("${con.outbox.tail-scan-limit:200}") long lim) {
        return new KafkaOutboxPublisher(omP.getIfAvailable(ObjectMapper::new), bs, cid, mb, rt, dt, st, lim); }
    @Bean OutboxRelayService outboxRelayService(OutboxRepository r, OutboxPublisher pb, Clock clk,
            @Value("${con.outbox.relay-producers:invoicing}") String csv,
            @Value("${con.outbox.relay-enabled:false}") boolean en, @Value("${con.outbox.poll-interval-ms:500}") long p,
            @Value("${con.outbox.batch-size:20}") int bs, @Value("${con.outbox.lease-seconds:10}") int ls,
            @Value("${con.outbox.retry-delay-ms:500}") long rm,
            @Value("${con.outbox.max-retry-delay-ms:5000}") long mrm) {
        List<String> ps = csv == null ? List.of(InvoicingRepository.PRODUCER_INVOICING)
            : Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
        return new OutboxRelayService(r, pb, clk,
            ps.isEmpty() ? List.of(InvoicingRepository.PRODUCER_INVOICING) : ps, en, p, bs, ls, rm, mrm, null); }
    static final class StoreHolder { final InvoicingRepository inv; final OutboxRepository ob;
        <T extends InvoicingRepository & OutboxRepository> StoreHolder(T r) { this.inv = r; this.ob = r; } } }
