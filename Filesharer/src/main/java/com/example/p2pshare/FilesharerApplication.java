package com.example.p2pshare;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@SpringBootApplication
@RestController
public class FilesharerApplication {

    public static void main(String[] args) {
        SpringApplication.run(FilesharerApplication.class, args);
    }

    @GetMapping("/")
    public String health() {
        return "VeloceDrop Signaling Server is Running";
    }
}
