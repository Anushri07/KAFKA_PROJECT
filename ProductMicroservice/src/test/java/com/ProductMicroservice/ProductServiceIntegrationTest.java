package com.ProductMicroservice;


import com.ProductMicroservice.rest.CreateProductRestModel;
import com.ProductMicroservice.service.ProductService;
import com.core.ProductCreatedEvent;
import jakarta.websocket.OnClose;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.TimeUnit;


@DirtiesContext        // each test will start with clean state
@TestInstance(TestInstance.Lifecycle.PER_CLASS)   // single instance for each test case
@ActiveProfiles("test")    //this will make test class look for application-test.properties
// used to start embedded kafka sever
@EmbeddedKafka(partitions = 3,count = 3,controlledShutdown = true)
@SpringBootTest(properties = "spring.kafka.producer.bootstrap-servers=${spring.embedded.kafka.brokers}")
public class ProductServiceIntegrationTest {

    @Autowired
    ProductService productService;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    Environment environment;

    private KafkaMessageListenerContainer<String, ProductCreatedEvent> container;

    private BlockingQueue<ConsumerRecord<String,ProductCreatedEvent>> records;

    @BeforeAll
    void setUp(){
        // responsible for creating kafka consumers using config properties
        DefaultKafkaConsumerFactory<String, Object> consumerFactory =
                new DefaultKafkaConsumerFactory<>(getConsumerProperties());

        // specifies kafka topic
        ContainerProperties containerProperties =
                new ContainerProperties(environment.getProperty("product-created-events-topic-name"));

        // helps to consume msg from the topic using provided consumer config
        container = new KafkaMessageListenerContainer<>(consumerFactory,containerProperties);

        // created a queue to store consumed kafka records
        records= new  LinkedBlockingDeque<>();

        //container message listener adds each record to the queue
        container.setupMessageListener((MessageListener<String,ProductCreatedEvent>) records::add);
        //start kafka msg listener container
        container.start();
        // wait kafka partitions to be assigned
        ContainerTestUtils.waitForAssignment(container,embeddedKafkaBroker.getPartitionsPerTopic());


    }

    @Test
    void testCreateProduct_whenGivenValidProductDetails_successfullySendsKafkaMessage() throws Exception {
        // Arrange
        String title="Google Pixel";
        BigDecimal price= new BigDecimal(98656);
        Integer quantity=3;

        CreateProductRestModel createProductRestModel = new CreateProductRestModel();
        createProductRestModel.setTitle(title);
        createProductRestModel.setPrice(price);
        createProductRestModel.setQuantity(quantity);

        // Act
        productService.createProduct(createProductRestModel);

        // Assert
        ConsumerRecord<String,ProductCreatedEvent> message = records.poll(3000, TimeUnit.MILLISECONDS);
        Assertions.assertNotNull(message);
        Assertions.assertNotNull(message.key());
        ProductCreatedEvent productCreatedEvent = message.value();
        Assertions.assertEquals(createProductRestModel.getQuantity(),productCreatedEvent.getQuantity());
        Assertions.assertEquals(createProductRestModel.getPrice(),productCreatedEvent.getPrice());
        Assertions.assertEquals(createProductRestModel.getTitle(),productCreatedEvent.getTitle());
    }

    private Map<String,Object> getConsumerProperties(){
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,embeddedKafkaBroker.getBrokersAsString(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class,
                ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class,
                ConsumerConfig.GROUP_ID_CONFIG, environment.getProperty("spring.kafka.consumer.group-id"),
                JsonDeserializer.TRUSTED_PACKAGES, environment.getProperty("spring.kafka.consumer.properties.spring.json.trusted.packages"),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,environment.getProperty("spring.kafka.consumer.auto-offset-reset")

        );
    }


    @AfterAll
    void tearDown(){
        container.stop();
    }

}
