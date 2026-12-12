package com.evpnc.invoicing;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
class CumulativeRegressionManifestTest {
    private static final List<String> SUITES = List.of("EV-J4-CAPTURE", "InvoiceSagaServiceTest",
        "InvoicingWalkingSkeletonSmokeTest", "InvoiceControllerWebMvcTest", "OpenApiContractTest",
        "CumulativeRegressionManifestTest", "SecurityAuthTest", "KafkaOutboxPublisherTest",
        "OutboxRelayServiceTest", "PostgresPersistenceAndOutboxTest",
        "InvoiceOutboxControllerAndDedupeTest", "GuestReceiptControllerWebMvcTest");
    @Test void manifestDeclaresAllCumulativeSuitesAsPass() throws Exception {
        Path m = Path.of("regression/MVP-4.manifest"); assertTrue(Files.exists(m)); String b = Files.readString(m);
        assertTrue(b.contains("[mvp4]") && b.contains("[invoicing-cumulative-suites]"));
        assertFalse(b.contains("| FAIL") || b.contains("| SKIP"));
        for (String s : SUITES) {
            boolean found = Arrays.stream(b.split("\\R")).anyMatch(l -> l.startsWith(s + " |") && l.endsWith("| PASS"));
            assertTrue(found, "Missing " + s);
        } } }
