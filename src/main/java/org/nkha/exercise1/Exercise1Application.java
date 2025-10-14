package org.nkha.exercise1;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.retry.annotation.EnableRetry;
import org.springframework.transaction.annotation.EnableTransactionManagement;

@SpringBootApplication
@EnableRetry
@EnableTransactionManagement
@EnableAspectJAutoProxy
@ComponentScan(basePackages = {
        "org.nkha.exercise1",
        "org.nkha.exercise1.customeAnnotation"
})
public class Exercise1Application {
    public static void main(String[] args) {
        SpringApplication.run(Exercise1Application.class, args);
    }
}
