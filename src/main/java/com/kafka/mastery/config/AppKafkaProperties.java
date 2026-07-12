package com.kafka.mastery.config;

import lombok.Getter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Typed access to the {@code app.topics.*} block in application.yml.
 * Centralising topic names avoids hard-coded strings scattered in the code.
 */
@Getter
@Component
@ConfigurationProperties(prefix = "app")
public class AppKafkaProperties {

    private final Topics  topics      = new Topics();
    private int           partitions  = 6;
    private short         replication = 1;

    public void setPartitions(int p)  { this.partitions  = p; }
    public void setReplication(short r) { this.replication = r; }

    @Getter
    public static class Topics {
        private String orders;
        private String ordersDlt;
        private String payments;
        private String enrichedOrders;
        private String revenueByRegion;
        private String fraudAlerts;

        public void setOrders(String v)          { this.orders          = v; }
        public void setOrdersDlt(String v)       { this.ordersDlt       = v; }
        public void setPayments(String v)        { this.payments        = v; }
        public void setEnrichedOrders(String v)  { this.enrichedOrders  = v; }
        public void setRevenueByRegion(String v) { this.revenueByRegion = v; }
        public void setFraudAlerts(String v)     { this.fraudAlerts     = v; }
    }
}
