package com.EmailNotificationMicroservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.web.client.RestTemplate;

@EnableKafka
@SpringBootApplication
@EnableJpaRepositories(basePackages = "com.EmailNotificationMicroservice.io")
public class EmailNotificationMicroserviceApplication {

    public static void main(String[] args) {
        SpringApplication.run(EmailNotificationMicroserviceApplication.class, args);
    }

    @Bean
        // will create a new instance of rest template Http Client and will put into spring application context
    RestTemplate getRestTemplate() {
        return new RestTemplate();
    }

}
