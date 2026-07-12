package com.kafka.mastery.producer;

import com.kafka.mastery.config.AppKafkaProperties;
import com.kafka.mastery.model.OrderEvent;
import com.kafka.mastery.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Demonstrates <b>Kafka transactions</b> (exactly-once semantics, EOS v2).
 *
 * <p>Both sends happen atomically — either both are visible to
 * consumers that use {@code isolation.level=read_committed}, or neither.
 *
 * <p>Common interview trap:
 * <ul>
 *   <li>Only {@code @Transactional} works with the {@link KafkaTransactionManager}.</li>
 *   <li>Consumers MUST set {@code isolation.level=read_committed} to skip aborted records.</li>
 *   <li>Every producer instance needs a unique {@code transactional.id}
 *       (Spring appends a suffix to the prefix).</li>
 * </ul>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TransactionalOrderPublisher {

    @Qualifier("txKafkaTemplate")
    private final KafkaTemplate<String, Object> txKafkaTemplate;
    private final AppKafkaProperties props;

    /**
     * Publishes an OrderEvent AND its matching PaymentEvent inside a single Kafka
     * transaction. If ANY send throws, both are rolled back.
     */
    @Transactional("kafkaTransactionManager")
    public void publishOrderWithPayment(OrderEvent order, PaymentEvent payment) {
        log.info("[TX-BEGIN] order={} payment={}", order.getOrderId(), payment.getPaymentId());

        txKafkaTemplate.send(props.getTopics().getOrders(),   order.getOrderId(),   order);
        txKafkaTemplate.send(props.getTopics().getPayments(), payment.getOrderId(), payment);

        // Uncomment to simulate rollback — both messages will be aborted.
        // if (order.getAmount().signum() < 0) throw new IllegalStateException("Negative amount");

        log.info("[TX-COMMIT] order={} payment={}", order.getOrderId(), payment.getPaymentId());
    }
}
