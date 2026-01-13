package com.EmailNotificationMicroservice;

import com.EmailNotificationMicroservice.handler.ProductCreatedEventHandler;
import com.EmailNotificationMicroservice.io.ProcessedEventEntity;
import com.EmailNotificationMicroservice.io.ProcessedEventRepository;
import com.core.ProductCreatedEvent;
import org.apache.commons.validator.Arg;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.hamcrest.core.IsNull;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.aggregator.ArgumentAccessException;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.http.*;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.web.client.RestTemplate;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@EmbeddedKafka
// used to configure addresses of kafka brokers that consumers will connect to
@SpringBootTest(properties = "spring.kafka.consumer.bootstrap-servers=${spring.embedded.kafka.brokers}")
public class ProductCreatedEventHandlerIntegrationTest {

    @MockBean
    ProcessedEventRepository processedEventRepository;

    @MockBean
    RestTemplate restTemplate;

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @SpyBean
    ProductCreatedEventHandler productCreatedEventHandler;

    @Test
    void testProductCreatedEventHandler_onProductCreated_handlesEvent() throws ExecutionException, InterruptedException {
        // Arrange
        ProductCreatedEvent productCreatedEvent = new ProductCreatedEvent();
        productCreatedEvent.setProductId(UUID.randomUUID().toString());
        productCreatedEvent.setTitle("Test Product");
        productCreatedEvent.setPrice(new BigDecimal(88777666));
        productCreatedEvent.setQuantity(10);

        String messageId = UUID.randomUUID().toString();
        String messageKey = productCreatedEvent.getProductId();

        ProducerRecord<String, Object> record = new ProducerRecord<>(
                "product-created-events-topic",
                messageKey,
                productCreatedEvent
        );
        record.headers().add("messageId",messageId.getBytes());
        record.headers().add(KafkaHeaders.RECEIVED_KEY,messageKey.getBytes());

        ProcessedEventEntity processedEventEntity = new ProcessedEventEntity();
        when(processedEventRepository.findByMessageId(any(String.class))).thenReturn(processedEventEntity);
        when(processedEventRepository.save(any(ProcessedEventEntity.class))).thenReturn(null);

        String responseBody = "{\"key\":\"value\"}";
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<String> responseEntity = new ResponseEntity<>(responseBody,headers, HttpStatus.OK);

        when(restTemplate.exchange(any(String.class),any(HttpMethod.class), isNull(),eq(String.class)))
                .thenReturn(responseEntity);


        // Act
        kafkaTemplate.send(record).get();

        // Assert
        ArgumentCaptor<String> messageIdCaptor = ArgumentCaptor.forClass(String.class);  // used to capture argument values
        ArgumentCaptor<String> messageKeyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<ProductCreatedEvent> eventCaptor = ArgumentCaptor.forClass(ProductCreatedEvent.class);

        verify(productCreatedEventHandler,timeout(50000).times(1))
                .handle(eventCaptor.capture(),messageIdCaptor.capture(),messageKeyCaptor.capture());

        Assertions.assertEquals(messageId,messageIdCaptor.getValue());
        Assertions.assertEquals(messageKey,messageKeyCaptor.getValue());
        Assertions.assertEquals(productCreatedEvent.getProductId(),eventCaptor.getValue().getProductId());


    }
}
