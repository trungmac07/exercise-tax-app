package com.exercise3.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;


@SpringBootApplication
@EnableAspectJAutoProxy
@ComponentScan(basePackages = {
        "com.exercise3.demo",
        "com.exercise3.audit"
})
@EnableJpaRepositories(basePackages = {
        "com.exercise3.demo",
        "com.exercise3.audit"
})
@EntityScan(basePackages = {
        "com.exercise3.demo",
        "com.exercise3.audit"
})
public class Application
{
    public static void main(String[] args)
    {
        SpringApplication.run(Application.class, args);
    }
}