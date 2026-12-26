package com.example.loggingdemo;

import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HealthController {
    public static final String INSTANCE = "ss17-bai04-" + ProcessHandle.current().pid();
    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of("status", "UP", "instance", INSTANCE);
    }
}
